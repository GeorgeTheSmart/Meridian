#pragma once
// TCP order-entry gateway: the network front door of the exchange.
//
//   clients ──TCP──▶ [epoll / WSAPoll] ──▶ recv into per-session buffer ──▶ wire::decode
//        ──▶ session checks ──▶ sink.route(Command)      (ShardedExchange, or any router)
//   sink fan-in ──▶ on_report(ExecReport) ──▶ owning session's tx buffer ──▶ send
//
// One thread runs everything (poll() in a busy loop, like the matching threads). Per
// session it keeps a fixed receive buffer and a fixed transmit buffer, allocated when
// the session connects; nothing is allocated per message.
//
// Policies, each a standard exchange-gateway rule:
//  * Back-pressure, not drops. If the engine's ring is full, the decoded message stays
//    in the receive buffer and the session stops being read. The kernel socket buffer
//    then fills, the TCP window closes, and the *client* blocks. No message is lost and
//    the gateway's memory stays bounded.
//  * Slow consumers are disconnected. If a client does not read its reports and its
//    transmit buffer overflows, the session is closed rather than letting it stall the
//    gateway (the alternative -- blocking -- would stall every other client).
//  * Malformed input closes the session (the stream can't be re-synchronised).
//  * Order ids are unique per trading day, exchange-wide. The gateway keeps
//    order id -> owning session, because ExecReports don't name a session and a fill
//    must reach both counterparties. The same table rejects a reused id up front (the
//    shards can't: each sees only its own instruments) and stops one session from
//    cancelling or modifying another session's orders. reset_day() clears it.
//    The table is client-keyed, so it uses FibonacciHash, not the identity hash the
//    engine uses for its own sequential ids (see DESIGN.md §3).
//  * A session is one TCP connection. Its orders stay live if it disconnects (no
//    cancel-on-disconnect here); their reports are counted as unroutable.

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <vector>

#include "meridian/engine.hpp"
#include "meridian/events.hpp"
#include "meridian/flat_hash_map.hpp"
#include "meridian/net/socket.hpp"
#include "meridian/protocol.hpp"
#include "meridian/shard_router.hpp"

namespace meridian::net {

struct GatewayConfig {
    const char* bind_ip = "127.0.0.1";
    std::uint16_t port = 0;                                // 0 = ephemeral (read it back with port())
    std::size_t max_sessions = 64;
    std::size_t rx_buffer = 64 * 1024;                     // per session
    std::size_t tx_buffer = std::size_t{1} << 20;          // per session; overflow = slow consumer
    std::size_t max_orders_per_day = std::size_t{1} << 20;  // capacity of the order-owner table
    bool allow_session_control = true;                     // accept 'S' messages (admin/test use)
};

struct GatewayStats {
    std::uint64_t sessions_opened = 0;
    std::uint64_t sessions_closed = 0;
    std::uint64_t sessions_refused = 0;    // max_sessions reached
    std::uint64_t messages_in = 0;         // commands decoded and dealt with
    std::uint64_t forwarded = 0;           // handed to the sink
    std::uint64_t local_rejects = 0;       // answered by the gateway itself
    std::uint64_t reports_out = 0;
    std::uint64_t unroutable_reports = 0;  // no live session owns the order
    std::uint64_t malformed = 0;           // sessions closed for a bad message
    std::uint64_t slow_consumers = 0;      // sessions closed for an overflowing tx buffer
    std::uint64_t backpressure = 0;        // times the sink's ring was full
};

template <class S>
concept CommandSink = requires(S& s, const Command& c) {
    { s.route(c) } -> std::same_as<RouteStatus>;
};

template <CommandSink Sink>
class OrderGateway {
    static constexpr std::uint64_t kListenerToken = ~std::uint64_t{0};

    struct Session {
        Socket sock;
        std::vector<std::byte> rx, tx;
        std::size_t rx_len = 0;
        std::size_t tx_len = 0;
        std::uint16_t gen = 0;  // bumps on every reuse of the slot, so a stale handle never matches
        bool open = false;
        bool stalled = false;   // holds decoded input the sink had no room for
    };

public:
    explicit OrderGateway(Sink& sink, const GatewayConfig& cfg = {})
        : sink_(sink), cfg_(cfg), owners_(cfg.max_orders_per_day), sessions_(cfg.max_sessions) {
        if (cfg.max_sessions == 0 || cfg.max_sessions > 0xFFFF)
            throw std::invalid_argument("GatewayConfig: max_sessions must be 1..65535");
        if (cfg.rx_buffer < 256 || cfg.tx_buffer < wire::kReportLen)
            throw std::invalid_argument("GatewayConfig: buffers too small");
        listener_ = tcp_listen(cfg.bind_ip, cfg.port);
        port_ = local_port(listener_.get());
        poller_.add(listener_.get(), kListenerToken);
        for (std::size_t i = cfg.max_sessions; i-- > 0;) free_.push_back(static_cast<std::uint32_t>(i));
    }

    OrderGateway(const OrderGateway&) = delete;
    OrderGateway& operator=(const OrderGateway&) = delete;

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] std::size_t session_count() const noexcept { return cfg_.max_sessions - free_.size(); }
    [[nodiscard]] const GatewayStats& stats() const noexcept { return stats_; }
    [[nodiscard]] std::size_t live_order_ids() const noexcept { return owners_.size(); }

    // One event-loop iteration: retry held-back input, accept, read + decode + route,
    // flush queued reports. Returns the number of commands forwarded to the sink.
    std::size_t poll(int timeout_ms = 0) {
        const std::uint64_t before = stats_.forwarded;
        if (stalled_ > 0)
            for (std::uint32_t i = 0; i < sessions_.size(); ++i)
                if (sessions_[i].open && sessions_[i].stalled) process_input(i);

        poller_.wait(pending_tx_ ? 0 : timeout_ms, events_);
        for (const Poller::Event& ev : events_) {
            if (ev.token == kListenerToken) {
                accept_all();
                continue;
            }
            const auto slot = static_cast<std::uint32_t>(ev.token);
            if (sessions_[slot].open && (ev.readable || ev.hangup)) read_from(slot);
        }
        flush_all();
        return static_cast<std::size_t>(stats_.forwarded - before);
    }

    // Deliver one engine report: to the owner of `id`, and for a fill also to the owner
    // of `counter_id` (once, if the same session owns both sides).
    void on_report(const ExecReport& r) {
        const std::uint32_t* a = owners_.find(r.id);
        const std::uint32_t first = a ? *a : kNoOwner;
        deliver(first, r);
        if ((r.type == EventType::Trade || r.type == EventType::AuctionTrade) && r.counter_id != 0) {
            const std::uint32_t* b = owners_.find(r.counter_id);
            if (b && *b != first) deliver(*b, r);
        }
    }

    // Start a new trading day: forget every order id.
    void reset_day() noexcept { owners_.clear(); }

private:
    static constexpr std::uint32_t kNoOwner = ~std::uint32_t{0};

    [[nodiscard]] std::uint32_t handle(std::uint32_t slot) const noexcept {
        return (std::uint32_t{sessions_[slot].gen} << 16) | slot;
    }

    void accept_all() {
        for (;;) {
            const socket_t c = ::accept(listener_.get(), nullptr, nullptr);
            if (c == kInvalidSocket) return;  // would block (or a transient error): try next poll
            if (free_.empty()) {
                close_socket(c);
                ++stats_.sessions_refused;
                continue;
            }
            const std::uint32_t slot = free_.back();
            free_.pop_back();
            Session& s = sessions_[slot];
            s.sock = Socket(c);
            try {
                set_nonblocking(c);
                set_nodelay(c);
                poller_.add(c, slot);
            } catch (...) {
                s.sock.reset();
                free_.push_back(slot);
                continue;
            }
            if (s.rx.size() != cfg_.rx_buffer) s.rx.assign(cfg_.rx_buffer, std::byte{0});
            if (s.tx.size() != cfg_.tx_buffer) s.tx.assign(cfg_.tx_buffer, std::byte{0});
            s.rx_len = s.tx_len = 0;
            ++s.gen;
            s.open = true;
            s.stalled = false;
            ++stats_.sessions_opened;
        }
    }

    void close_session(std::uint32_t slot) noexcept {
        Session& s = sessions_[slot];
        if (!s.open) return;
        poller_.remove(s.sock.get());
        s.sock.reset();
        s.open = false;
        if (s.stalled) --stalled_;
        s.stalled = false;
        s.rx_len = s.tx_len = 0;
        free_.push_back(slot);
        ++stats_.sessions_closed;
    }

    // One recv per readiness event (level-triggered, so leftovers are reported again):
    // keeps one chatty client from monopolising the loop.
    void read_from(std::uint32_t slot) {
        Session& s = sessions_[slot];
        if (s.stalled) return;  // don't read more until the held input is delivered
        const long n = recv_some(s.sock.get(), s.rx.data() + s.rx_len, s.rx.size() - s.rx_len);
        if (n > 0) {
            s.rx_len += static_cast<std::size_t>(n);
            process_input(slot);
        } else if (n == 0 || !would_block(last_error())) {
            close_session(slot);
        }
    }

    void process_input(std::uint32_t slot) {
        Session& s = sessions_[slot];
        const bool was_stalled = s.stalled;
        s.stalled = false;
        std::size_t off = 0;
        while (off < s.rx_len) {
            Command c{};
            const wire::DecodeResult d = wire::decode(s.rx.data() + off, s.rx_len - off, c);
            if (d.status == wire::DecodeStatus::Incomplete) break;
            if (d.status == wire::DecodeStatus::Malformed) {
                ++stats_.malformed;
                if (was_stalled) --stalled_;
                close_session(slot);
                return;
            }
            c.ts = now_ns();
            if (!admit(slot, c)) {
                s.stalled = true;
                ++stats_.backpressure;
                break;
            }
            ++stats_.messages_in;
            if (!s.open) {  // a local reject overflowed this session's tx buffer and closed it
                if (was_stalled) --stalled_;
                return;
            }
            off += d.consumed;
        }
        if (off > 0) {
            std::memmove(s.rx.data(), s.rx.data() + off, s.rx_len - off);
            s.rx_len -= off;
        }
        if (s.stalled && !was_stalled) ++stalled_;
        if (!s.stalled && was_stalled) --stalled_;
    }

    // Returns false only on back-pressure (retry the same message later).
    bool admit(std::uint32_t slot, const Command& c) {
        const std::uint32_t me = handle(slot);
        switch (c.type) {
            case Command::Type::Add: {
                RejectReason why = RejectReason::None;
                if (c.id == 0) why = RejectReason::InvalidId;
                else if (owners_.contains(c.id)) why = RejectReason::DuplicateId;
                else if (owners_.size() >= owners_.max_elements()) why = RejectReason::PoolExhausted;
                if (why != RejectReason::None) {
                    reject(slot, {EventType::Rejected, c.side, why, c.id, 0, c.price, c.qty, 0, 0, c.instrument, c.ts});
                    return true;
                }
                switch (sink_.route(c)) {
                    case RouteStatus::Backpressure: return false;
                    case RouteStatus::UnknownInstrument:
                        reject(slot, {EventType::Rejected, c.side, RejectReason::UnknownInstrument, c.id, 0, c.price,
                                      c.qty, 0, 0, c.instrument, c.ts});
                        return true;
                    case RouteStatus::Ok:
                        owners_.insert(c.id, me);  // before any report for it can be polled (same thread)
                        ++stats_.forwarded;
                        return true;
                }
                return true;
            }
            case Command::Type::Cancel:
            case Command::Type::Modify: {
                const std::uint32_t* owner = owners_.find(c.id);
                RejectReason why = RejectReason::None;
                if (owner == nullptr || *owner != me) why = RejectReason::UnknownOrder;  // not yours = not found
                if (why == RejectReason::None) {
                    const RouteStatus st = sink_.route(c);
                    if (st == RouteStatus::Backpressure) return false;
                    if (st == RouteStatus::Ok) {
                        ++stats_.forwarded;
                        return true;
                    }
                    why = RejectReason::UnknownInstrument;
                }
                reject(slot, {EventType::Rejected, Side::Buy, why, c.id, 0, 0, 0, 0, 0, c.instrument, c.ts});
                return true;
            }
            case Command::Type::Session: {
                if (!cfg_.allow_session_control) {
                    ++stats_.local_rejects;
                    return true;
                }
                if (sink_.route(c) == RouteStatus::Backpressure) return false;
                ++stats_.forwarded;
                return true;
            }
            default:
                return true;  // control commands cannot be decoded off the wire
        }
    }

    void reject(std::uint32_t slot, const ExecReport& r) {
        ++stats_.local_rejects;
        deliver(handle(slot), r);
    }

    void deliver(std::uint32_t h, const ExecReport& r) {
        const std::uint32_t slot = h & 0xFFFFu;
        if (h == kNoOwner || slot >= sessions_.size()) {
            ++stats_.unroutable_reports;
            return;
        }
        Session& s = sessions_[slot];
        if (!s.open || s.gen != static_cast<std::uint16_t>(h >> 16)) {
            ++stats_.unroutable_reports;
            return;
        }
        if (s.tx_len + wire::kReportLen > s.tx.size()) {
            ++stats_.slow_consumers;
            close_session(slot);
            return;
        }
        wire::encode_report(s.tx.data() + s.tx_len, r);
        s.tx_len += wire::kReportLen;
        ++stats_.reports_out;
        pending_tx_ = true;
    }

    void flush_all() {
        if (!pending_tx_) return;
        pending_tx_ = false;
        for (std::uint32_t i = 0; i < sessions_.size(); ++i) {
            Session& s = sessions_[i];
            if (!s.open || s.tx_len == 0) continue;
            const long n = send_some(s.sock.get(), s.tx.data(), s.tx_len);
            if (n > 0) {
                const auto sent = static_cast<std::size_t>(n);
                std::memmove(s.tx.data(), s.tx.data() + sent, s.tx_len - sent);
                s.tx_len -= sent;
            } else if (n < 0 && !would_block(last_error())) {
                close_session(i);
                continue;
            }
            if (s.tx_len > 0) pending_tx_ = true;
        }
    }

    Sink& sink_;
    GatewayConfig cfg_;
    Socket listener_;
    std::uint16_t port_ = 0;
    Poller poller_;
    std::vector<Poller::Event> events_;
    FlatHashMap<std::uint32_t, FibonacciHash> owners_;  // order id -> session handle
    std::vector<Session> sessions_;
    std::vector<std::uint32_t> free_;
    std::size_t stalled_ = 0;
    bool pending_tx_ = false;
    GatewayStats stats_;
};

}  // namespace meridian::net
