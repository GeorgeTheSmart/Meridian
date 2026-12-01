#pragma once
// UDP market-data feed: a sequenced, packetised event stream (MoldUDP64-style), a
// publisher, and a receiver with gap detection and A/B line arbitration.
//
// Packet (<= 1400 B, fits one Ethernet frame even through a tunnel):
//   header  24 B : u32 magic "APXM", u16 version, u16 count, u64 seq of the first message,
//                  u64 publisher send time (ns)
//   message 48 B : u8 event, u8 side, u8 reason, u8 0, u32 instrument, u64 order_id,
//                  u64 counter_id, i64 price, u32 qty, u32 leaves, u32 counter_leaves, u32 0
//
// Why this shape (it is how exchange feeds such as NSE's tick-by-tick and Nasdaq's ITCH
// over MoldUDP64 work):
//  * Multicast: one send reaches every subscriber; the exchange's cost does not grow
//    with the number of consumers, and nobody gets the data earlier than anybody else.
//  * UDP has no retransmission, so every message carries a sequence number (the header
//    holds the first one and the count). A receiver detects loss as a jump.
//  * Exchanges publish the same stream on two independent lines (A and B, different
//    switches/paths). The receiver takes each sequence number from whichever line
//    delivers it first and drops the copy: a packet lost on one line is usually present
//    on the other. FeedArbiter does exactly that.
//  * A gap that both lines lost is recorded and skipped. Production receivers then
//    request a retransmission or rebuild from a snapshot channel; that recovery service
//    is out of scope here.
//  * Several events are batched into one datagram; the publisher flushes once per
//    event-loop iteration, so batching adds no waiting.
//
// Content: every public execution event (order accepted / modified / cancelled /
// triggered, trades, auction trades) -- a market-by-order stream. Rejections are
// private and never published. ExecReports carry no client identity, so the feed is
// anonymous by construction.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "meridian/engine.hpp"
#include "meridian/events.hpp"
#include "meridian/net/socket.hpp"
#include "meridian/protocol.hpp"

namespace meridian::net {

namespace md {
inline constexpr std::uint32_t kMagic = 0x4D585041u;  // "APXM" in little-endian byte order
inline constexpr std::uint16_t kVersion = 1;
inline constexpr std::size_t kHeaderLen = 24;
inline constexpr std::size_t kMsgLen = 48;
inline constexpr std::size_t kMaxPacket = 1400;
inline constexpr std::size_t kMaxMsgs = (kMaxPacket - kHeaderLen) / kMsgLen;  // 28

[[nodiscard]] constexpr bool is_public(EventType t) noexcept { return t != EventType::Rejected; }

inline void encode_msg(std::byte* p, const ExecReport& r) noexcept {
    using wire::store;
    store<std::uint8_t>(p, static_cast<std::uint8_t>(r.type));
    store<std::uint8_t>(p + 1, static_cast<std::uint8_t>(r.side));
    store<std::uint8_t>(p + 2, static_cast<std::uint8_t>(r.reason));
    store<std::uint8_t>(p + 3, 0);
    store<std::uint32_t>(p + 4, r.instrument);
    store<std::uint64_t>(p + 8, r.id);
    store<std::uint64_t>(p + 16, r.counter_id);
    store<std::int64_t>(p + 24, r.price);
    store<std::uint32_t>(p + 32, r.qty);
    store<std::uint32_t>(p + 36, r.leaves);
    store<std::uint32_t>(p + 40, r.counter_leaves);
    store<std::uint32_t>(p + 44, 0);
}

[[nodiscard]] inline ExecReport decode_msg(const std::byte* p) noexcept {
    using wire::load;
    ExecReport r;
    r.type = static_cast<EventType>(load<std::uint8_t>(p));
    r.side = static_cast<Side>(load<std::uint8_t>(p + 1));
    r.reason = static_cast<RejectReason>(load<std::uint8_t>(p + 2));
    r.instrument = load<std::uint32_t>(p + 4);
    r.id = load<std::uint64_t>(p + 8);
    r.counter_id = load<std::uint64_t>(p + 16);
    r.price = load<std::int64_t>(p + 24);
    r.qty = load<std::uint32_t>(p + 32);
    r.leaves = load<std::uint32_t>(p + 36);
    r.counter_leaves = load<std::uint32_t>(p + 40);
    return r;
}
}  // namespace md

struct FeedConfig {
    std::string address = "239.192.0.1";  // multicast group, or a unicast address
    std::uint16_t port = 30001;           // 0 on a receiver = ephemeral (unicast tests)
    std::string interface_ip;             // multicast: local interface ("" = OS default)
    int ttl = 1;                          // multicast hops: 1 = this subnet only
    bool loopback = true;                 // multicast: also deliver to listeners on this host
};

inline long send_datagram(socket_t s, const void* p, std::size_t n, const sockaddr_in& to) noexcept {
#ifdef _WIN32
    return ::sendto(s, static_cast<const char*>(p), static_cast<int>(n), 0, reinterpret_cast<const sockaddr*>(&to),
                    static_cast<int>(sizeof to));
#else
    return static_cast<long>(::sendto(s, p, n, 0, reinterpret_cast<const sockaddr*>(&to), sizeof to));
#endif
}

class MarketDataPublisher {
public:
    explicit MarketDataPublisher(const FeedConfig& cfg) : dest_(make_addr(cfg.address.c_str(), cfg.port)) {
        init();
        sock_ = Socket(::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP));
        if (!sock_) throw_net("socket(UDP)");
        if (is_multicast(dest_)) {
            set_opt<int>(sock_.get(), IPPROTO_IP, IP_MULTICAST_TTL, cfg.ttl, "IP_MULTICAST_TTL");
            set_opt<int>(sock_.get(), IPPROTO_IP, IP_MULTICAST_LOOP, cfg.loopback ? 1 : 0, "IP_MULTICAST_LOOP");
            if (!cfg.interface_ip.empty()) {
                const sockaddr_in itf = make_addr(cfg.interface_ip.c_str(), 0);
                set_opt<in_addr>(sock_.get(), IPPROTO_IP, IP_MULTICAST_IF, itf.sin_addr, "IP_MULTICAST_IF");
            }
        }
        set_nonblocking(sock_.get());  // a full socket buffer drops a packet; it never stalls the gateway
    }

    // Queue one event (private events are skipped). Sends when the packet is full.
    void publish(const ExecReport& r) noexcept {
        if (!md::is_public(r.type)) return;
        md::encode_msg(buf_ + md::kHeaderLen + count_ * md::kMsgLen, r);
        if (++count_ == md::kMaxMsgs) flush();
    }

    // Send the partially filled packet, if any. Call once per event-loop iteration.
    void flush() noexcept {
        if (count_ == 0) return;
        using wire::store;
        store<std::uint32_t>(buf_, md::kMagic);
        store<std::uint16_t>(buf_ + 4, md::kVersion);
        store<std::uint16_t>(buf_ + 6, static_cast<std::uint16_t>(count_));
        store<std::uint64_t>(buf_ + 8, next_seq_);
        store<std::uint64_t>(buf_ + 16, now_ns());
        const std::size_t len = md::kHeaderLen + count_ * md::kMsgLen;
        if (send_datagram(sock_.get(), buf_, len, dest_) != static_cast<long>(len)) ++send_errors_;
        // The sequence advances even if the send failed: receivers must see the gap.
        next_seq_ += count_;
        messages_ += count_;
        ++packets_;
        count_ = 0;
    }

    [[nodiscard]] std::uint64_t next_seq() const noexcept { return next_seq_; }
    [[nodiscard]] std::uint64_t packets() const noexcept { return packets_; }
    [[nodiscard]] std::uint64_t messages() const noexcept { return messages_; }
    [[nodiscard]] std::uint64_t send_errors() const noexcept { return send_errors_; }

private:
    Socket sock_;
    sockaddr_in dest_;
    std::byte buf_[md::kMaxPacket]{};
    std::size_t count_ = 0;
    std::uint64_t next_seq_ = 1;
    std::uint64_t packets_ = 0, messages_ = 0, send_errors_ = 0;
};

// Sequence tracking for one logical stream fed by one or more lines. Transport-free, so
// it can be tested deterministically.
class FeedArbiter {
public:
    struct Stats {
        std::uint64_t delivered = 0;
        std::uint64_t duplicates = 0;  // already delivered (the other line was faster, or a replay)
        std::uint64_t gaps = 0;        // jumps in the sequence
        std::uint64_t missed = 0;      // messages lost in those jumps
    };

    explicit FeedArbiter(std::uint64_t first_expected = 1) noexcept : expected_(first_expected) {}

    // A packet holding messages [first, first+count). Calls deliver(index_in_packet, seq)
    // for each message not seen before, in sequence order.
    template <class F>
    void on_packet(std::uint64_t first, std::uint32_t count, F&& deliver) {
        const std::uint64_t end = first + count;
        if (end <= expected_) {
            stats_.duplicates += count;
            return;
        }
        std::uint32_t skip = 0;
        if (first < expected_) {
            skip = static_cast<std::uint32_t>(expected_ - first);
            stats_.duplicates += skip;
        } else if (first > expected_) {
            ++stats_.gaps;
            stats_.missed += first - expected_;
        }
        for (std::uint32_t i = skip; i < count; ++i) deliver(i, first + i);
        stats_.delivered += count - skip;
        expected_ = end;
    }

    [[nodiscard]] std::uint64_t expected() const noexcept { return expected_; }
    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }

private:
    std::uint64_t expected_;
    Stats stats_;
};

class MarketDataReceiver {
public:
    // One line, or two (A/B) carrying the same stream.
    explicit MarketDataReceiver(const std::vector<FeedConfig>& lines) {
        init();
        for (const FeedConfig& cfg : lines) {
            Socket s(::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP));
            if (!s) throw_net("socket(UDP)");
            const sockaddr_in group = make_addr(cfg.address.c_str(), cfg.port);
            const bool mcast = is_multicast(group);
            // Several processes on one host may listen to the same feed.
            set_opt<int>(s.get(), SOL_SOCKET, SO_REUSEADDR, 1, "SO_REUSEADDR");
            try {
                set_opt<int>(s.get(), SOL_SOCKET, SO_RCVBUF, 4 << 20, "SO_RCVBUF");  // absorb bursts
            } catch (...) {
            }
            // Multicast: bind the port on all interfaces, then join the group.
            const sockaddr_in local = mcast ? make_addr(nullptr, cfg.port) : group;
            if (::bind(s.get(), reinterpret_cast<const sockaddr*>(&local), sizeof local) != 0) throw_net("bind(UDP)");
            if (mcast) {
                ip_mreq m{};
                m.imr_multiaddr = group.sin_addr;
                m.imr_interface = make_addr(cfg.interface_ip.c_str(), 0).sin_addr;
                set_opt<ip_mreq>(s.get(), IPPROTO_IP, IP_ADD_MEMBERSHIP, m, "IP_ADD_MEMBERSHIP");
            }
            set_nonblocking(s.get());
            ports_.push_back(local_port(s.get()));
            lines_.push_back(std::move(s));
        }
    }

    [[nodiscard]] std::uint16_t port(std::size_t line = 0) const { return ports_.at(line); }

    // Drain every line; on_msg(std::uint64_t seq, const ExecReport&) for each new message,
    // in sequence order. ExecReport::ts carries the publisher's send time.
    template <class F>
    std::size_t poll(F&& on_msg) {
        std::size_t n = 0;
        std::byte buf[2048];
        for (Socket& s : lines_) {
            for (;;) {
                const long len = recv_some(s.get(), buf, sizeof buf);
                if (len <= 0) break;  // nothing more (or an error: try again next poll)
                ++packets_;
                using wire::load;
                const auto ulen = static_cast<std::size_t>(len);
                if (ulen < md::kHeaderLen || load<std::uint32_t>(buf) != md::kMagic ||
                    load<std::uint16_t>(buf + 4) != md::kVersion) {
                    ++malformed_;
                    continue;
                }
                const std::uint16_t count = load<std::uint16_t>(buf + 6);
                if (count > md::kMaxMsgs || ulen != md::kHeaderLen + count * md::kMsgLen) {
                    ++malformed_;
                    continue;
                }
                const std::uint64_t first = load<std::uint64_t>(buf + 8);
                const std::uint64_t sent = load<std::uint64_t>(buf + 16);
                arbiter_.on_packet(first, count, [&](std::uint32_t i, std::uint64_t seq) {
                    ExecReport r = md::decode_msg(buf + md::kHeaderLen + i * md::kMsgLen);
                    r.ts = sent;
                    on_msg(seq, static_cast<const ExecReport&>(r));
                    ++n;
                });
            }
        }
        return n;
    }

    [[nodiscard]] const FeedArbiter::Stats& stats() const noexcept { return arbiter_.stats(); }
    [[nodiscard]] std::uint64_t packets() const noexcept { return packets_; }
    [[nodiscard]] std::uint64_t malformed() const noexcept { return malformed_; }

private:
    std::vector<Socket> lines_;
    std::vector<std::uint16_t> ports_;
    FeedArbiter arbiter_;
    std::uint64_t packets_ = 0, malformed_ = 0;
};

}  // namespace meridian::net
