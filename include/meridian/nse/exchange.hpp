#pragma once
// meridian::nse::Exchange -- a multi-instrument, NSE-style matching engine.
//
// What it adds on top of the core OrderBook (see docs/NSE_RULES.md for sources):
//   * Instruments with NSE tick sizes, daily price bands (circuit limits), market lots.
//   * Order types: LIMIT, MARKET, SL (stop-loss limit), SL-M (stop-loss market);
//     validity DAY / IOC; disclosed quantity (>= 10% of order qty).
//   * Market Price Protection (NSE/CMTR/54851): market orders need an LTP, trade only
//     within +/-X% of LTP, and an unfilled DAY remainder is passivated as a limit order.
//   * Stop-loss book: SL/SL-M released when LTP reaches the trigger (cascades handled),
//     with the trigger time as the new time priority.
//   * PAN-style self-trade prevention with "cancel passive" (default) / "cancel active".
//   * Sessions: pre-open call auction (revised 2026 timeline: market+limit entry, then
//     limit-only, random closure, auction, buffer), continuous trading, close (DAY orders
//     expire).
//   * Market data per instrument, like a broker terminal's market-depth window: LTP, last
//     qty, OHLC, volume, average traded price (VWAP), total buy/sell qty, 5-level depth,
//     circuit limits, and the indicative equilibrium price during pre-open.
//
// External prices are paise; the books work in tick indices. One Exchange is driven by
// one thread (single writer); it shares one order pool and id index across all of its
// instruments, so thousands of symbols do not need thousands of pools.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "meridian/engine.hpp"
#include "meridian/events.hpp"
#include "meridian/nse/call_auction.hpp"
#include "meridian/nse/instrument.hpp"
#include "meridian/nse/stop_book.hpp"
#include "meridian/order_book.hpp"
#include "meridian/protocol.hpp"
#include "meridian/snapshot.hpp"

namespace meridian::nse {

enum class Session : std::uint8_t {
    Closed,            // before 9:00
    PreOpen,           // 9:00-9:05  market + limit orders
    PreOpenLimitOnly,  // 9:05-random closure  limit orders only; market orders frozen
    PreOpenFrozen,     // after random closure: book frozen until the auction
    Buffer,            // auction done (9:10-9:12), transition until 9:15
    Continuous,        // 9:15-15:30 normal market
    PostClose,         // after 15:30 (DAY orders expired)
};

constexpr const char* to_string(Session s) noexcept {
    switch (s) {
        case Session::Closed:           return "CLOSED";
        case Session::PreOpen:          return "PRE-OPEN (market+limit)";
        case Session::PreOpenLimitOnly: return "PRE-OPEN (limit only)";
        case Session::PreOpenFrozen:    return "PRE-OPEN (frozen)";
        case Session::Buffer:           return "BUFFER";
        case Session::Continuous:       return "NORMAL MARKET";
        case Session::PostClose:        return "CLOSED (post-close)";
    }
    return "?";
}

enum class SessionAction : std::uint8_t {
    BeginPreOpen = 1,     // 9:00
    EndMarketOrderEntry,  // 9:05
    ClosePreOpenEntry,    // random closure in the last two minutes of order entry
    RunOpeningAuction,    // 9:10 equilibrium price + matching + carry-forward
    OpenContinuous,       // 9:15
    CloseMarket,          // 15:30
};

struct ExchangeConfig {
    std::vector<InstrumentSpec> instruments;
    std::size_t max_orders = 1u << 20;          // resting regular-book orders, all instruments together
    std::size_t max_stop_orders = 1u << 16;     // pending stop-loss orders, all instruments together
    std::size_t max_auction_orders = 1u << 14;  // pre-open orders per instrument
};

struct NewOrder {
    OrderId       id = 0;
    std::uint32_t instrument = 0;
    Side          side = Side::Buy;
    OrderType     type = OrderType::Limit;  // Limit, Market, StopLimit (SL), StopMarket (SL-M); IOC = Limit+IOC
    Validity      validity = Validity::Day;
    Paise         price = 0;                // limit price (Limit, SL)
    Paise         trigger = 0;              // trigger price (SL, SL-M)
    Qty           qty = 0;
    Qty           disclosed = 0;            // 0 = fully disclosed
    TraderId      client = 0;               // PAN-equivalent client id for self-trade prevention (0 = none)
    StpMode       stp = StpMode::CancelPassive;
};

struct DepthRow {
    Paise price = 0;
    std::uint64_t qty = 0;
    std::uint32_t orders = 0;
};

struct Quote {
    std::uint32_t instrument = 0;
    Session session = Session::Closed;
    Paise ltp = 0, open = 0, high = 0, low = 0, prev_close = 0, close = 0;
    Qty last_qty = 0;
    std::uint64_t volume = 0;
    std::uint64_t trades = 0;
    double avg_price = 0;  // volume-weighted average traded price, paise
    std::uint64_t total_buy_qty = 0, total_sell_qty = 0;
    Paise lower_circuit = 0, upper_circuit = 0, tick = 0;
    std::array<DepthRow, 5> bids{}, asks{};
    std::uint8_t bid_levels = 0, ask_levels = 0;
    bool indicative_found = false;  // pre-open only
    Paise indicative_price = 0;
    std::uint64_t indicative_qty = 0;
};

template <class Listener>  // unconstrained: used as a template template argument
class Exchange {
    struct Instrument;

    // Listener handed to each OrderBook: converts tick indices back to paise, tags the
    // instrument, updates market statistics, and forwards to the real listener.
    struct Tap {
        Exchange* ex;
        Instrument* in;
        void on_event(const ExecReport& r) { ex->on_book_event(*in, r); }
    };

    struct Stats {
        Paise ltp = 0, open = 0, high = 0, low = 0, close = 0;
        Qty last_qty = 0;
        std::uint64_t volume = 0, trades = 0;
        long double turnover = 0;
        bool traded = false;
    };

    struct Instrument {
        Instrument(Exchange* ex, std::uint32_t id_, const InstrumentSpec& s, const Bands& b, OrderStore<>& store,
                   StopStore& ss, AuctionIndex& ai, std::size_t auction_cap)
            : id(id_), spec(s), bands(b), tap{ex, this},
              book(BookConfig{b.lower / b.tick, b.upper / b.tick, 0, id_}, tap, store),
              stops(b.lower / b.tick, b.upper / b.tick, ss, id_),
              auction(id_, auction_cap, ai) {}
        std::uint32_t id;
        InstrumentSpec spec;
        Bands bands;
        Tap tap;
        OrderBook<Tap> book;
        StopLadder stops;
        AuctionBook auction;
        Stats st;
    };

public:
    Exchange(const ExchangeConfig& cfg, Listener& l)
        : l_(l),
          fingerprint_(compute_fingerprint(cfg)),
          store_(cfg.max_orders),
          stop_store_(cfg.max_stop_orders),
          auction_index_(cfg.max_auction_orders * std::max<std::size_t>(1, cfg.instruments.size())) {
        instruments_.reserve(cfg.instruments.size());
        for (const InstrumentSpec& s : cfg.instruments) {
            const auto id = static_cast<std::uint32_t>(instruments_.size());
            instruments_.push_back(std::make_unique<Instrument>(this, id, s, compute_bands(s), store_, stop_store_,
                                                                auction_index_, cfg.max_auction_orders));
        }
    }

    Exchange(const Exchange&) = delete;
    Exchange& operator=(const Exchange&) = delete;

    // ------------------------------------------------------------ reference data
    [[nodiscard]] std::size_t instrument_count() const noexcept { return instruments_.size(); }
    [[nodiscard]] std::optional<std::uint32_t> find_symbol(std::string_view sym) const {
        for (const auto& in : instruments_)
            if (in->spec.symbol == sym) return in->id;
        return std::nullopt;
    }
    [[nodiscard]] const InstrumentSpec& spec(std::uint32_t i) const { return instruments_.at(i)->spec; }
    [[nodiscard]] const Bands& bands(std::uint32_t i) const { return instruments_.at(i)->bands; }
    [[nodiscard]] Session session() const noexcept { return session_; }

    // ------------------------------------------------------------------- orders
    void new_order(const NewOrder& order) {
        NewOrder o = order;
        if (o.type == OrderType::IOC) {
            o.type = OrderType::Limit;
            o.validity = Validity::IOC;
        }
        Instrument* in = inst(o.instrument);
        if (in == nullptr) [[unlikely]] return reject(o, RejectReason::UnknownInstrument);
        const bool pre = session_ == Session::PreOpen || session_ == Session::PreOpenLimitOnly;
        if (!pre && session_ != Session::Continuous) [[unlikely]] return reject(o, RejectReason::SessionClosed);
        if (o.id == 0) [[unlikely]] return reject(o, RejectReason::InvalidId);
        if (o.qty == 0) [[unlikely]] return reject(o, RejectReason::InvalidQty);
        if (o.qty % in->spec.lot != 0) [[unlikely]] return reject(o, RejectReason::InvalidLot);

        const bool is_stop = o.type == OrderType::StopLimit || o.type == OrderType::StopMarket;
        const bool is_market = o.type == OrderType::Market || o.type == OrderType::StopMarket;
        if (!is_market) {
            if (const auto r = check_price(*in, o.price); r != RejectReason::None) [[unlikely]] return reject(o, r);
        } else {
            o.price = 0;
        }
        if (is_stop) {
            if (const auto r = check_price(*in, o.trigger); r != RejectReason::None) [[unlikely]] return reject(o, r);
            if (o.type == OrderType::StopLimit &&
                ((o.side == Side::Buy && o.trigger > o.price) || (o.side == Side::Sell && o.trigger < o.price)))
                [[unlikely]] return reject(o, RejectReason::InvalidTrigger);
        } else {
            o.trigger = 0;
        }
        if (o.disclosed > 0) {
            const bool ok = !is_market && o.validity == Validity::Day && o.disclosed <= o.qty &&
                            std::uint64_t{o.disclosed} * 10 >= o.qty && o.disclosed % in->spec.lot == 0;
            if (!ok) [[unlikely]] return reject(o, RejectReason::InvalidDisclosedQty);
        }
        if (known_id(o.id)) [[unlikely]] return reject(o, RejectReason::DuplicateId);

        if (pre) return pre_open_order(*in, o);

        if (o.type == OrderType::Market && !in->st.traded) [[unlikely]] return reject(o, RejectReason::NoLtp);
        if (is_stop) {
            StopOrder so;
            so.id = o.id;
            so.trigger = o.trigger / in->bands.tick;
            so.limit = o.price / in->bands.tick;
            so.qty = o.qty;
            so.disclosed = o.disclosed;
            so.client = o.client;
            so.side = o.side;
            so.market = o.type == OrderType::StopMarket;
            so.validity = o.validity;
            so.stp = o.stp;
            if (!in->stops.add(so)) [[unlikely]] return reject(o, RejectReason::PoolExhausted);
            emit(*in, {EventType::Accepted, o.side, RejectReason::None, o.id, 0, o.price, o.qty, o.qty, 0, 0});
            process_triggers(*in);  // already-satisfied trigger fires immediately
            return;
        }
        in->book.submit(make_spec(*in, o));
        process_triggers(*in);
    }

    void cancel(std::uint32_t instrument, OrderId id) {
        Instrument* in = inst(instrument);
        if (in == nullptr) [[unlikely]] return reject_id(instrument, id, RejectReason::UnknownInstrument);
        switch (session_) {
            case Session::PreOpen:
            case Session::PreOpenLimitOnly: {
                AuctionOrder* a = in->auction.find(id);
                if (a == nullptr) return reject_id(instrument, id, RejectReason::UnknownOrder);
                if (a->market && session_ == Session::PreOpenLimitOnly)
                    return reject_id(instrument, id, RejectReason::NotAllowedInSession);
                const ExecReport ev{EventType::Cancelled, a->side, RejectReason::None, id, 0,
                                    a->market ? 0 : a->price * in->bands.tick, a->open(), 0, 0, 0};
                in->auction.cancel(a);
                return emit(*in, ev);
            }
            case Session::Continuous: {
                if (StopOrder* so = in->stops.find(id)) {
                    const ExecReport ev{EventType::Cancelled, so->side, RejectReason::None, id, 0,
                                        so->market ? 0 : so->limit * in->bands.tick, so->qty, 0, 0, 0};
                    in->stops.remove(so);
                    return emit(*in, ev);
                }
                return in->book.cancel(id);
            }
            default:
                return reject_id(instrument, id, RejectReason::SessionClosed);
        }
    }

    // New price / trigger (paise) and new total quantity. qty == 0 cancels.
    void modify(std::uint32_t instrument, OrderId id, Paise price, Paise trigger, Qty qty) {
        Instrument* in = inst(instrument);
        if (in == nullptr) [[unlikely]] return reject_id(instrument, id, RejectReason::UnknownInstrument);
        const Paise tick = in->bands.tick;
        if (qty % in->spec.lot != 0) return reject_id(instrument, id, RejectReason::InvalidLot);

        if (session_ == Session::PreOpen || session_ == Session::PreOpenLimitOnly) {
            AuctionOrder* a = in->auction.find(id);
            if (a == nullptr) return reject_id(instrument, id, RejectReason::UnknownOrder);
            if (a->market && session_ == Session::PreOpenLimitOnly)
                return reject_id(instrument, id, RejectReason::NotAllowedInSession);
            if (qty == 0) return cancel(instrument, id);
            if (!a->market)
                if (const auto r = check_price(*in, price); r != RejectReason::None) return reject_id(instrument, id, r);
            in->auction.modify(a, a->market ? 0 : price / tick, qty);
            return emit(*in, {EventType::Modified, a->side, RejectReason::None, id, 0, a->market ? 0 : price, qty, qty, 0, 0});
        }
        if (session_ != Session::Continuous) return reject_id(instrument, id, RejectReason::SessionClosed);

        if (StopOrder* so = in->stops.find(id)) {
            if (qty == 0) return cancel(instrument, id);
            if (!so->market)
                if (const auto r = check_price(*in, price); r != RejectReason::None) return reject_id(instrument, id, r);
            if (const auto r = check_price(*in, trigger); r != RejectReason::None) return reject_id(instrument, id, r);
            if (!so->market && ((so->side == Side::Buy && trigger > price) || (so->side == Side::Sell && trigger < price)))
                return reject_id(instrument, id, RejectReason::InvalidTrigger);
            StopOrder copy = *so;
            in->stops.remove(so);  // replace: loses time priority among stops at the same trigger
            copy.trigger = trigger / tick;
            copy.limit = so_limit(copy, price, tick);
            copy.qty = qty;
            if (copy.disclosed >= qty) copy.disclosed = 0;
            in->stops.add(copy);
            emit(*in, {EventType::Modified, copy.side, RejectReason::None, id, 0, copy.market ? 0 : price, qty, qty, 0, 0});
            return process_triggers(*in);
        }

        const Order* o = in->book.find(id);
        if (o == nullptr) return reject_id(instrument, id, RejectReason::UnknownOrder);
        if (qty > 0) {
            if (const auto r = check_price(*in, price); r != RejectReason::None) return reject_id(instrument, id, r);
            if (o->disclosed > 0 && o->disclosed < qty && std::uint64_t{o->disclosed} * 10 < qty)
                return reject_id(instrument, id, RejectReason::InvalidDisclosedQty);
        }
        in->book.modify(id, price / tick, qty);
        process_triggers(*in);
    }

    // ------------------------------------------------------------------ sessions
    bool apply(SessionAction a) {
        switch (a) {
            case SessionAction::BeginPreOpen:        return begin_pre_open();
            case SessionAction::EndMarketOrderEntry: return end_market_order_entry();
            case SessionAction::ClosePreOpenEntry:   return close_pre_open_entry();
            case SessionAction::RunOpeningAuction:   return run_opening_auction();
            case SessionAction::OpenContinuous:      return open_continuous();
            case SessionAction::CloseMarket:         return close_market();
        }
        return false;
    }

    bool begin_pre_open() { return transition(Session::Closed, Session::PreOpen); }
    bool end_market_order_entry() { return transition(Session::PreOpen, Session::PreOpenLimitOnly); }
    bool close_pre_open_entry() {
        if (session_ != Session::PreOpen && session_ != Session::PreOpenLimitOnly) return false;
        session_ = Session::PreOpenFrozen;
        return true;
    }
    bool run_opening_auction() {
        if (session_ != Session::PreOpenFrozen) return false;
        for (auto& in : instruments_) opening_auction(*in);
        session_ = Session::Buffer;
        return true;
    }
    // From Buffer (after the auction) or straight from Closed (no pre-open).
    bool open_continuous() {
        if (session_ != Session::Buffer && session_ != Session::Closed) return false;
        session_ = Session::Continuous;
        return true;
    }
    bool close_market() {
        if (session_ != Session::Continuous) return false;
        for (auto& in : instruments_) {
            while (StopOrder* so = in->stops.any()) {
                const ExecReport ev{EventType::Cancelled, so->side, RejectReason::EndOfDay, so->id, 0,
                                    so->market ? 0 : so->limit * in->bands.tick, so->qty, 0, 0, 0};
                in->stops.remove(so);
                emit(*in, ev);
            }
            in->book.cancel_all(RejectReason::EndOfDay);
            // Simplification: NSE's official close comes from the closing session / last-30-min
            // VWAP; here the close is the last traded price (or previous close if no trade).
            in->st.close = in->st.traded ? in->st.ltp : in->spec.prev_close;
        }
        session_ = Session::PostClose;
        return true;
    }

    // ---------------------------------------------------------------- market data
    [[nodiscard]] Quote quote(std::uint32_t id) const {
        const Instrument& in = *instruments_.at(id);
        const Paise tick = in.bands.tick;
        Quote q;
        q.instrument = id;
        q.session = session_;
        q.ltp = in.st.ltp;
        q.open = in.st.open;
        q.high = in.st.high;
        q.low = in.st.low;
        q.close = in.st.close;
        q.prev_close = in.spec.prev_close;
        q.last_qty = in.st.last_qty;
        q.volume = in.st.volume;
        q.trades = in.st.trades;
        q.avg_price = in.st.volume ? static_cast<double>(in.st.turnover / static_cast<long double>(in.st.volume)) : 0.0;
        q.lower_circuit = in.bands.lower;
        q.upper_circuit = in.bands.upper;
        q.tick = tick;
        if (session_ == Session::PreOpen || session_ == Session::PreOpenLimitOnly || session_ == Session::PreOpenFrozen) {
            const Equilibrium eq = in.auction.equilibrium(reference_ticks(in));
            q.indicative_found = eq.found;
            q.indicative_price = eq.price * tick;
            q.indicative_qty = eq.qty;
            q.total_buy_qty = in.auction.open_qty(Side::Buy);
            q.total_sell_qty = in.auction.open_qty(Side::Sell);
            return q;
        }
        in.book.for_each_level(Side::Buy, 5, [&](Price p, std::uint64_t v, std::uint32_t n) {
            q.bids[q.bid_levels++] = {p * tick, v, n};
        });
        in.book.for_each_level(Side::Sell, 5, [&](Price p, std::uint64_t v, std::uint32_t n) {
            q.asks[q.ask_levels++] = {p * tick, v, n};
        });
        constexpr auto all = std::numeric_limits<std::size_t>::max();
        in.book.for_each_level(Side::Buy, all, [&](Price, std::uint64_t v, std::uint32_t) { q.total_buy_qty += v; });
        in.book.for_each_level(Side::Sell, all, [&](Price, std::uint64_t v, std::uint32_t) { q.total_sell_qty += v; });
        return q;
    }

    // Open orders of an instrument across the regular book, stop book and pre-open book.
    [[nodiscard]] std::size_t open_orders(std::uint32_t id) const {
        const Instrument& in = *instruments_.at(id);
        return in.book.order_count() + in.stops.size() + in.auction.live_count();
    }
    // Is `id` open (resting or pending trigger) on this instrument in the continuous session?
    [[nodiscard]] bool is_open(std::uint32_t inst_id, OrderId id) {
        Instrument* in = inst(inst_id);
        return in && (in->book.contains(id) || in->stops.find(id) != nullptr);
    }
    [[nodiscard]] std::size_t pending_stops(std::uint32_t id) const { return instruments_.at(id)->stops.size(); }
    [[nodiscard]] std::optional<Paise> best_bid(std::uint32_t id) const { return scale(*instruments_.at(id), instruments_.at(id)->book.best_bid()); }
    [[nodiscard]] std::optional<Paise> best_ask(std::uint32_t id) const { return scale(*instruments_.at(id), instruments_.at(id)->book.best_ask()); }

    // ----------------------------------------------------------- engine adapter
    void handle(const Command& c) {
        switch (c.type) {
            case Command::Type::Add:
                new_order({c.id, c.instrument, c.side, c.ord_type, c.validity, c.price, c.trigger, c.qty, c.disclosed,
                           c.trader, c.stp});
                break;
            case Command::Type::Cancel:  cancel(c.instrument, c.id); break;
            case Command::Type::Modify:  modify(c.instrument, c.id, c.price, c.trigger, c.qty); break;
            case Command::Type::Session: apply(static_cast<SessionAction>(c.session_action)); break;
            case Command::Type::Stop:
            case Command::Type::Snapshot: break;  // handled by the engine runtime
        }
    }

    // ---------------------------------------------------------------- snapshots
    // A snapshot is the complete state that future events depend on: session, per-symbol
    // statistics (LTP drives stops and MPP), every resting order in queue order, every
    // pending stop in trigger/FIFO order, and the pre-open book. Loading it into a freshly
    // constructed Exchange with the same config, then feeding both the same commands,
    // produces identical events (tested). Pool/index *layout* is not captured: it does
    // not influence behaviour.

    [[nodiscard]] std::uint64_t snapshot_fingerprint() const noexcept { return fingerprint_; }

    void save(ByteWriter& w) const {
        w.put<std::uint32_t>(static_cast<std::uint32_t>(instruments_.size()));
        w.put<std::uint8_t>(static_cast<std::uint8_t>(session_));
        for (const auto& in : instruments_) {
            const Stats& st = in->st;
            w.put(st.ltp); w.put(st.open); w.put(st.high); w.put(st.low); w.put(st.close);
            w.put(st.last_qty); w.put(st.volume); w.put(st.trades);
            put_long_double(w, st.turnover);
            w.put<std::uint8_t>(st.traded);

            w.put<std::uint64_t>(in->book.order_count());
            in->book.for_each_resting([&](const Order& o) {
                w.put(o.id); w.put(o.price); w.put(o.qty); w.put(o.hidden); w.put(o.disclosed); w.put(o.trader);
                w.put<std::uint8_t>(static_cast<std::uint8_t>(o.side));
                w.put<std::uint8_t>(static_cast<std::uint8_t>(o.stp));
            });

            w.put<std::uint64_t>(in->stops.size());
            in->stops.for_each([&](const StopOrder& s) {
                w.put(s.id); w.put(s.trigger); w.put(s.limit); w.put(s.qty); w.put(s.disclosed); w.put(s.client);
                w.put<std::uint8_t>(static_cast<std::uint8_t>(s.side));
                w.put<std::uint8_t>(s.market);
                w.put<std::uint8_t>(static_cast<std::uint8_t>(s.validity));
                w.put<std::uint8_t>(static_cast<std::uint8_t>(s.stp));
            });

            w.put<std::uint64_t>(in->auction.sequence());
            w.put<std::uint64_t>(in->auction.slots());
            in->auction.for_each_slot([&](const AuctionOrder& a) {
                w.put(a.id); w.put(a.price); w.put(a.qty); w.put(a.filled); w.put(a.client); w.put(a.seq);
                w.put<std::uint8_t>(static_cast<std::uint8_t>(a.side));
                w.put<std::uint8_t>(a.market);
                w.put<std::uint8_t>(a.live);
                w.put<std::uint8_t>(static_cast<std::uint8_t>(a.stp));
            });
        }
    }

    // Load an image produced by save() into a *freshly constructed* Exchange with the
    // same configuration. Returns false on malformed input (the Exchange must then be
    // discarded); the caller checks the fingerprint and the file CRC first.
    [[nodiscard]] bool load(ByteReader& r) {
        if (!pristine()) return false;
        if (r.get<std::uint32_t>() != instruments_.size()) return false;
        const auto session = r.get<std::uint8_t>();
        if (session > static_cast<std::uint8_t>(Session::PostClose)) return false;
        session_ = static_cast<Session>(session);
        for (auto& in : instruments_) {
            Stats& st = in->st;
            st.ltp = r.get<Paise>(); st.open = r.get<Paise>(); st.high = r.get<Paise>(); st.low = r.get<Paise>();
            st.close = r.get<Paise>(); st.last_qty = r.get<Qty>(); st.volume = r.get<std::uint64_t>();
            st.trades = r.get<std::uint64_t>();
            if (!get_long_double(r, st.turnover)) return false;
            st.traded = r.get<std::uint8_t>() != 0;

            const auto n_orders = r.get<std::uint64_t>();
            for (std::uint64_t i = 0; i < n_orders && r.ok(); ++i) {
                typename OrderBook<Tap>::RestingOrder o;
                o.id = r.get<OrderId>(); o.price = r.get<Price>(); o.qty = r.get<Qty>(); o.hidden = r.get<Qty>();
                o.disclosed = r.get<Qty>(); o.trader = r.get<TraderId>();
                const auto side = r.get<std::uint8_t>(), stp = r.get<std::uint8_t>();
                if (side > 1 || stp > 1 || known_id(o.id)) return false;
                o.side = static_cast<Side>(side);
                o.stp = static_cast<StpMode>(stp);
                if (!r.ok() || !in->book.restore(o)) return false;
            }

            const auto n_stops = r.get<std::uint64_t>();
            for (std::uint64_t i = 0; i < n_stops && r.ok(); ++i) {
                StopOrder s;
                s.id = r.get<OrderId>(); s.trigger = r.get<Price>(); s.limit = r.get<Price>(); s.qty = r.get<Qty>();
                s.disclosed = r.get<Qty>(); s.client = r.get<TraderId>();
                const auto side = r.get<std::uint8_t>(), market = r.get<std::uint8_t>();
                const auto validity = r.get<std::uint8_t>(), stp = r.get<std::uint8_t>();
                if (!r.ok() || side > 1 || market > 1 || validity > 1 || stp > 1 || s.id == 0 ||
                    !in->stops.in_range(s.trigger) || known_id(s.id))
                    return false;
                s.side = static_cast<Side>(side);
                s.market = market != 0;
                s.validity = static_cast<Validity>(validity);
                s.stp = static_cast<StpMode>(stp);
                if (!in->stops.add(s)) return false;
            }

            in->auction.restore_sequence(r.get<std::uint64_t>());
            const auto n_slots = r.get<std::uint64_t>();
            for (std::uint64_t i = 0; i < n_slots && r.ok(); ++i) {
                AuctionOrder a;
                a.id = r.get<OrderId>(); a.price = r.get<Price>(); a.qty = r.get<Qty>(); a.filled = r.get<Qty>();
                a.client = r.get<TraderId>(); a.seq = r.get<std::uint64_t>();
                const auto side = r.get<std::uint8_t>(), market = r.get<std::uint8_t>();
                const auto live = r.get<std::uint8_t>(), stp = r.get<std::uint8_t>();
                if (!r.ok() || side > 1 || market > 1 || live > 1 || stp > 1 || (live && known_id(a.id))) return false;
                a.side = static_cast<Side>(side);
                a.market = market != 0;
                a.live = live != 0;
                a.stp = static_cast<StpMode>(stp);
                if (!in->auction.restore_slot(a)) return false;
            }
        }
        return r.ok();
    }

private:
    friend struct Tap;

    [[nodiscard]] Instrument* inst(std::uint32_t i) noexcept { return i < instruments_.size() ? instruments_[i].get() : nullptr; }

    static std::uint64_t compute_fingerprint(const ExchangeConfig& cfg) noexcept {
        Fnv1a f;
        f.string("meridian.nse.Exchange/1");
        f.value<std::uint64_t>(cfg.instruments.size());
        for (const InstrumentSpec& s : cfg.instruments) {
            f.string(s.symbol);
            f.value(s.prev_close); f.value(s.band_pct); f.value(s.tick); f.value(s.lot); f.value(s.mpp_bps);
            f.value<std::uint8_t>(s.pre_open);
        }
        // Capacities change when PoolExhausted fires, so they are part of the behaviour.
        f.value<std::uint64_t>(cfg.max_orders);
        f.value<std::uint64_t>(cfg.max_stop_orders);
        f.value<std::uint64_t>(cfg.max_auction_orders);
        return f.h;
    }

    [[nodiscard]] bool pristine() const noexcept {
        if (session_ != Session::Closed) return false;
        for (const auto& in : instruments_)
            if (in->book.order_count() || in->stops.size() || in->auction.slots() || in->st.traded || in->st.trades)
                return false;
        return true;
    }

    // Turnover is a long double (x87 80-bit on x86 GCC/Clang, 64-bit on MSVC/ARM). Only
    // the value bytes are written, so the image is byte-for-byte deterministic.
    static constexpr std::size_t kLongDoubleBytes = std::numeric_limits<long double>::digits == 64 ? 10 : sizeof(long double);
    static void put_long_double(ByteWriter& w, long double v) {
        w.put<std::uint8_t>(static_cast<std::uint8_t>(kLongDoubleBytes));
        w.put_bytes(&v, kLongDoubleBytes);
    }
    static bool get_long_double(ByteReader& r, long double& v) {
        if (r.get<std::uint8_t>() != kLongDoubleBytes) return false;
        unsigned char b[sizeof(long double)] = {};
        if (!r.get_bytes(b, kLongDoubleBytes)) return false;
        std::memcpy(&v, b, sizeof v);
        return true;
    }

    static std::optional<Paise> scale(const Instrument& in, std::optional<Price> t) {
        return t ? std::optional<Paise>(*t * in.bands.tick) : std::nullopt;
    }

    bool transition(Session from, Session to) {
        if (session_ != from) return false;
        session_ = to;
        return true;
    }

    [[nodiscard]] bool known_id(OrderId id) const noexcept {
        return store_.index.contains(id) || stop_store_.index.contains(id) || auction_index_.contains(id);
    }

    [[nodiscard]] static RejectReason check_price(const Instrument& in, Paise p) noexcept {
        if (p <= 0 || p % in.bands.tick != 0) return RejectReason::InvalidTick;
        if (p < in.bands.lower || p > in.bands.upper) return RejectReason::PriceBand;
        return RejectReason::None;
    }

    static Price so_limit(const StopOrder& s, Paise price, Paise tick) noexcept { return s.market ? 0 : price / tick; }

    // Previous close as a tick index, clamped into the band (auction tie-break / fallback).
    [[nodiscard]] static Price reference_ticks(const Instrument& in) noexcept {
        const Paise t = in.bands.tick;
        const Paise r = (in.spec.prev_close + t / 2) / t * t;
        return std::clamp(r, in.bands.lower, in.bands.upper) / t;
    }

    // Market Price Protection bound in ticks: buy up to LTP*(1+X), sell down to LTP*(1-X).
    [[nodiscard]] static Price mpp_bound(const Instrument& in, Side side) noexcept {
        const Paise ltp = in.st.ltp, tick = in.bands.tick;
        const auto bps = static_cast<Paise>(in.spec.mpp_bps);
        if (side == Side::Buy) {
            const Paise p = ltp * (10'000 + bps) / 10'000 / tick * tick;
            return std::min(p, in.bands.upper) / tick;
        }
        const Paise raw = (ltp * (10'000 - bps) + 9'999) / 10'000;
        const Paise p = (raw + tick - 1) / tick * tick;
        return std::max(p, in.bands.lower) / tick;
    }

    [[nodiscard]] OrderSpec make_spec(const Instrument& in, const NewOrder& o) const noexcept {
        OrderSpec s;
        s.id = o.id;
        s.side = o.side;
        s.qty = o.qty;
        s.disclosed = o.disclosed;
        s.client = o.client;
        s.stp = o.stp;
        if (o.type == OrderType::Market) {
            s.limit = mpp_bound(in, o.side);
            s.remainder = o.validity == Validity::IOC ? Remainder::Cancel : Remainder::Passivate;
            s.fallback_price = in.st.ltp / in.bands.tick;
            s.report_price = 0;
        } else {
            s.limit = o.price / in.bands.tick;
            s.remainder = o.validity == Validity::IOC ? Remainder::Cancel : Remainder::Rest;
            s.report_price = s.limit;
        }
        return s;
    }

    void pre_open_order(Instrument& in, const NewOrder& o) {
        if (!in.spec.pre_open) return reject(o, RejectReason::NotAllowedInSession);
        // Revised pre-open: no SL, IOC or disclosed-quantity orders; market orders only in the first window.
        if (o.type == OrderType::StopLimit || o.type == OrderType::StopMarket || o.validity == Validity::IOC ||
            o.disclosed > 0 || (o.type == OrderType::Market && session_ != Session::PreOpen))
            return reject(o, RejectReason::NotAllowedInSession);
        AuctionOrder a;
        a.id = o.id;
        a.market = o.type == OrderType::Market;
        a.price = a.market ? 0 : o.price / in.bands.tick;
        a.qty = o.qty;
        a.client = o.client;
        a.side = o.side;
        a.stp = o.stp;
        if (!in.auction.add(a)) return reject(o, RejectReason::PoolExhausted);
        emit(in, {EventType::Accepted, o.side, RejectReason::None, o.id, 0, o.price, o.qty, o.qty, 0, 0});
    }

    void opening_auction(Instrument& in) {
        const Paise tick = in.bands.tick;
        const Equilibrium eq = in.auction.equilibrium(reference_ticks(in));
        if (eq.found) {
            const Paise px = eq.price * tick;
            in.auction.match(eq, [&](const AuctionOrder& b, const AuctionOrder& s, Qty f) {
                record_trade(in, px, f);
                emit(in, {EventType::AuctionTrade, Side::Buy, RejectReason::None, b.id, s.id, px, f, b.open(), s.open(), 0});
            });
            in.st.open = px;  // the equilibrium price is the official open
        }
        // Carry forward with original time priority; market orders become limits at EP
        // (or the previous close if no price was discovered).
        const Price carry = eq.found ? eq.price : reference_ticks(in);
        in.auction.for_each_open_by_time([&](const AuctionOrder& a) {
            OrderSpec s;
            s.id = a.id;
            s.side = a.side;
            s.qty = a.open();
            s.client = a.client;
            s.stp = a.stp;
            s.remainder = Remainder::Rest;
            s.limit = a.market ? carry : a.price;
            s.report_price = s.limit;
            if (a.market)
                emit(in, {EventType::Modified, a.side, RejectReason::MarketToLimit, a.id, 0, carry * tick, s.qty, s.qty, 0, 0});
            in.book.inject(s);
        });
        in.auction.clear();
    }

    // Release every stop whose trigger the LTP has reached; repeat because a released
    // stop can trade and move the LTP into further triggers (cascade).
    // Order: buy stops (lowest trigger first) before sell stops, re-evaluated after each release.
    void process_triggers(Instrument& in) {
        if (session_ != Session::Continuous || !in.st.traded) return;
        const Paise tick = in.bands.tick;
        for (;;) {
            const Price ltp = in.st.ltp / tick;
            StopOrder* so = in.stops.next_triggered(Side::Buy, ltp);
            if (so == nullptr) so = in.stops.next_triggered(Side::Sell, ltp);
            if (so == nullptr) return;
            const StopOrder c = *so;
            in.stops.remove(so);
            emit(in, {EventType::Triggered, c.side, RejectReason::None, c.id, 0, c.market ? 0 : c.limit * tick, c.qty,
                      c.qty, 0, 0});
            OrderSpec s;
            s.id = c.id;
            s.side = c.side;
            s.qty = c.qty;
            s.disclosed = c.disclosed;
            s.client = c.client;
            s.stp = c.stp;
            if (c.market) {
                s.limit = mpp_bound(in, c.side);  // MPP band from the LTP at the time of trigger
                s.remainder = c.validity == Validity::IOC ? Remainder::Cancel : Remainder::Passivate;
                s.fallback_price = ltp;
                s.report_price = 0;
            } else {
                s.limit = c.limit;
                s.remainder = c.validity == Validity::IOC ? Remainder::Cancel : Remainder::Rest;
                s.report_price = c.limit;
            }
            in.book.inject(s);  // enters the regular book with the trigger time as its time priority
        }
    }

    void record_trade(Instrument& in, Paise px, Qty q) noexcept {
        Stats& st = in.st;
        if (!st.traded) {
            st.traded = true;
            if (st.open == 0) st.open = px;
            st.high = st.low = px;
        } else {
            st.high = std::max(st.high, px);
            st.low = std::min(st.low, px);
        }
        st.ltp = px;
        st.last_qty = q;
        st.volume += q;
        st.turnover += static_cast<long double>(px) * q;
        ++st.trades;
    }

    void on_book_event(Instrument& in, ExecReport r) {
        r.instrument = in.id;
        r.price *= in.bands.tick;
        if (r.type == EventType::Trade) record_trade(in, r.price, r.qty);
        l_.on_event(r);
    }

    void emit(Instrument& in, ExecReport r) {
        r.instrument = in.id;
        l_.on_event(r);
    }

    void reject(const NewOrder& o, RejectReason why) {
        l_.on_event({EventType::Rejected, o.side, why, o.id, 0, o.price, o.qty, 0, 0, o.instrument});
    }

    void reject_id(std::uint32_t instrument, OrderId id, RejectReason why) {
        l_.on_event({EventType::Rejected, Side::Buy, why, id, 0, 0, 0, 0, 0, instrument});
    }

    Listener& l_;
    std::uint64_t fingerprint_;
    OrderStore<> store_;
    StopStore stop_store_;
    AuctionIndex auction_index_;
    std::vector<std::unique_ptr<Instrument>> instruments_;
    Session session_ = Session::Closed;
};

template <std::size_t InCapacity = (1u << 16), std::size_t OutCapacity = (1u << 17)>
using ExchangeEngine = EngineRunner<Exchange, ExchangeConfig, InCapacity, OutCapacity>;

}  // namespace meridian::nse
