// Tests for the NSE-style exchange layer (meridian::nse).
#include <algorithm>
#include <cstdint>
#include <map>
#include <random>
#include <thread>
#include <unordered_map>
#include <vector>

#include "../support/alloc_counter.hpp"
#include "meridian/nse/exchange.hpp"
#include "nse_fixtures.hpp"
#include "test_framework.hpp"

using namespace meridian;
using namespace meridian::nse;

namespace {

struct Rec {
    std::vector<ExecReport> ev;
    void on_event(const ExecReport& e) { ev.push_back(e); }
    void clear() { ev.clear(); }
    std::vector<ExecReport> of(EventType t) const {
        std::vector<ExecReport> r;
        for (auto& e : ev) if (e.type == t) r.push_back(e);
        return r;
    }
    const ExecReport& last() const { return ev.back(); }
};

constexpr Side B = Side::Buy;
constexpr Side S = Side::Sell;
using OT = OrderType;

// Rs 1,000.00 stock -> tick Rs 0.05, 10% band -> 900.00 .. 1100.00
ExchangeConfig one(Paise prev_close = 1000'00, std::uint32_t band = 10, Qty lot = 1) {
    ExchangeConfig c;
    InstrumentSpec s;
    s.symbol = "TESTCO";
    s.prev_close = prev_close;
    s.band_pct = band;
    s.lot = lot;
    c.instruments.push_back(s);
    c.max_orders = 10'000;
    c.max_stop_orders = 1'000;
    c.max_auction_orders = 1'000;
    return c;
}

NewOrder lim(OrderId id, Side s, Paise px, Qty q, TraderId client = 0) {
    NewOrder o;
    o.id = id; o.side = s; o.price = px; o.qty = q; o.client = client;
    return o;
}
NewOrder mkt(OrderId id, Side s, Qty q) {
    NewOrder o;
    o.id = id; o.side = s; o.type = OT::Market; o.qty = q;
    return o;
}
NewOrder stop(OrderId id, Side s, Paise trigger, Paise px, Qty q, bool market = false) {
    NewOrder o;
    o.id = id; o.side = s; o.type = market ? OT::StopMarket : OT::StopLimit; o.trigger = trigger; o.price = px; o.qty = q;
    return o;
}

template <class Ex>
void open_without_preopen(Ex& ex) { CHECK(ex.open_continuous()); }

template <class Ex>
void set_ltp(Ex& ex, Paise px, OrderId& next) {  // print one trade at px
    ex.new_order(lim(next++, S, px, 1, 900));
    ex.new_order(lim(next++, B, px, 1, 901));
}

}  // namespace

// ======================================================= reference data

TEST(nse_tick_size_table) {
    CHECK_EQ(nse_tick_size(249'99), 1);
    CHECK_EQ(nse_tick_size(250'00), 5);
    CHECK_EQ(nse_tick_size(1000'00), 5);
    CHECK_EQ(nse_tick_size(1000'05), 10);
    CHECK_EQ(nse_tick_size(5000'00), 10);
    CHECK_EQ(nse_tick_size(7500'00), 50);
    CHECK_EQ(nse_tick_size(15000'00), 100);
    CHECK_EQ(nse_tick_size(25000'00), 500);
}

TEST(nse_price_bands_snap_to_tick) {
    InstrumentSpec s;
    s.prev_close = 2450'55;  // tick 0.10
    s.band_pct = 20;
    const Bands b = compute_bands(s);
    CHECK_EQ(b.tick, 10);
    CHECK_EQ(b.lower, 1960'50);  // 1960.44 rounded *up* to the tick
    CHECK_EQ(b.upper, 2940'60);  // 2940.66 rounded *down* to the tick
    CHECK_EQ(format_rupees(b.lower), std::string("1960.50"));
}

// ======================================================= validation

TEST(nse_order_validation) {
    Rec r;
    Exchange<Rec> ex(one(1000'00, 10, 5), r);  // lot 5
    ex.new_order(lim(1, B, 1000'00, 5));
    CHECK_EQ(r.last().reason, RejectReason::SessionClosed);
    open_without_preopen(ex);
    r.clear();
    ex.new_order(lim(1, B, 1000'03, 5));   // not a 0.05 multiple
    ex.new_order(lim(2, B, 1100'05, 5));   // above upper circuit
    ex.new_order(lim(3, B, 899'95, 5));    // below lower circuit
    ex.new_order(lim(4, B, 1000'00, 7));   // not a lot multiple
    ex.new_order(mkt(5, B, 5));            // no LTP yet today
    NewOrder dq = lim(6, B, 1000'00, 100); dq.disclosed = 5;  // < 10%
    ex.new_order(dq);
    NewOrder dqm = mkt(7, B, 100); dqm.disclosed = 50;        // DQ needs a limit order
    ex.new_order(dqm);
    ex.new_order(stop(8, B, 1010'00, 1005'00, 5));             // buy SL: trigger above limit
    ex.new_order(stop(9, S, 990'00, 995'00, 5));               // sell SL: trigger below limit
    NewOrder ui = lim(10, B, 1000'00, 5); ui.instrument = 3;
    ex.new_order(ui);
    ex.new_order(lim(11, B, 1000'00, 5));
    ex.new_order(stop(11, S, 990'00, 985'00, 5));              // duplicate id across books
    auto rj = r.of(EventType::Rejected);
    CHECK_EQ(rj.size(), 11u);
    const RejectReason want[] = {RejectReason::InvalidTick, RejectReason::PriceBand, RejectReason::PriceBand,
                                 RejectReason::InvalidLot, RejectReason::NoLtp, RejectReason::InvalidDisclosedQty,
                                 RejectReason::InvalidDisclosedQty, RejectReason::InvalidTrigger,
                                 RejectReason::InvalidTrigger, RejectReason::UnknownInstrument, RejectReason::DuplicateId};
    for (std::size_t i = 0; i < rj.size() && i < 11; ++i) CHECK_EQ(rj[i].reason, want[i]);
}

TEST(nse_prices_are_reported_in_paise) {
    Rec r;
    Exchange<Rec> ex(one(2450'00, 20), r);  // tick 0.10
    open_without_preopen(ex);
    ex.new_order(lim(1, S, 2450'10, 10));
    ex.new_order(lim(2, B, 2451'00, 4));
    auto t = r.of(EventType::Trade);
    CHECK_EQ(t.size(), 1u);
    CHECK_EQ(t[0].price, 2450'10);
    CHECK_EQ(t[0].instrument, 0u);
    CHECK_EQ(*ex.best_ask(0), 2450'10);
}

// ======================================================= stop-loss

TEST(nse_stop_loss_buy_and_sell_trigger_on_ltp) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    OrderId next = 100;
    set_ltp(ex, 1000'00, next);
    ex.new_order(stop(1, B, 1005'00, 1010'00, 10));  // buy SL: fires when LTP >= 1005
    ex.new_order(stop(2, S, 995'00, 990'00, 10));    // sell SL: fires when LTP <= 995
    CHECK_EQ(ex.pending_stops(0), 2u);
    set_ltp(ex, 1004'95, next);
    CHECK_EQ(ex.pending_stops(0), 2u);
    r.clear();
    set_ltp(ex, 1005'00, next);
    CHECK_EQ(r.of(EventType::Triggered).size(), 1u);
    CHECK_EQ(r.of(EventType::Triggered)[0].id, 1u);
    CHECK_EQ(ex.pending_stops(0), 1u);
    CHECK_EQ(*ex.best_bid(0), 1010'00);              // released as a limit order at 1010
    ex.cancel(0, 1);
    set_ltp(ex, 995'00, next);
    CHECK_EQ(ex.pending_stops(0), 0u);
    CHECK_EQ(*ex.best_ask(0), 990'00);
}

TEST(nse_triggered_stop_gets_trigger_time_priority) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    OrderId next = 100;
    set_ltp(ex, 1000'00, next);
    ex.new_order(stop(1, S, 995'00, 990'00, 10));  // entered first...
    ex.new_order(lim(2, S, 990'00, 10));           // ...but this rests first
    set_ltp(ex, 995'00, next);                     // trigger: #1 joins the queue *behind* #2
    r.clear();
    ex.new_order(lim(3, B, 990'00, 10));
    CHECK_EQ(r.of(EventType::Trade)[0].counter_id, 2u);
}

TEST(nse_stop_cascade) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    OrderId next = 100;
    set_ltp(ex, 1000'00, next);
    ex.new_order(lim(10, B, 994'00, 5));
    ex.new_order(lim(11, B, 989'00, 5));
    ex.new_order(lim(12, B, 980'00, 5));
    ex.new_order(stop(1, S, 995'00, 985'00, 5));   // fires at 995, sells into 994 -> LTP 994
    ex.new_order(stop(2, S, 990'00, 985'00, 5));   // which does not reach 990 ...
    ex.new_order(stop(3, S, 994'00, 985'00, 5));   // ... but does reach 994 -> sells into 989 -> fires #2
    r.clear();
    set_ltp(ex, 995'00, next);
    auto trig = r.of(EventType::Triggered);
    CHECK_EQ(trig.size(), 3u);
    if (trig.size() == 3) {
        CHECK_EQ(trig[0].id, 1u);
        CHECK_EQ(trig[1].id, 3u);
        CHECK_EQ(trig[2].id, 2u);
    }
    CHECK_EQ(ex.quote(0).ltp, 989'00);  // last fill was #3 into the 989 bid
    CHECK_EQ(*ex.best_ask(0), 985'00);  // #2 found no bid >= 985 (only 980 left) and rests
}

TEST(nse_stop_market_uses_price_protection) {
    Rec r;
    Exchange<Rec> ex(one(), r);  // MPP 5%
    open_without_preopen(ex);
    OrderId next = 100;
    set_ltp(ex, 1000'00, next);
    ex.new_order(lim(10, S, 1049'95, 5));
    ex.new_order(lim(11, S, 1060'00, 5));
    ex.new_order(stop(1, B, 1000'00, 0, 10, /*market=*/true));  // fires immediately (LTP already 1000)
    CHECK_EQ(r.of(EventType::Triggered).back().id, 1u);
    CHECK_EQ(r.of(EventType::Trade).back().price, 1049'95);       // inside +5% band
    CHECK_EQ(r.last().reason, RejectReason::PriceProtection);    // remainder: counter only beyond 1050
}

// ======================================================= market orders (MPP)

TEST(nse_market_order_passivation) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    OrderId next = 100;
    set_ltp(ex, 1000'00, next);
    ex.new_order(lim(1, S, 1001'00, 3));
    ex.new_order(lim(2, B, 998'00, 3));
    r.clear();
    ex.new_order(mkt(3, B, 10));  // fills 3 @1001, remainder 7 passivated at best bid 998.00
    CHECK_EQ(r.of(EventType::Trade).size(), 1u);
    CHECK_EQ(r.last().type, EventType::Modified);
    CHECK_EQ(r.last().reason, RejectReason::MarketToLimit);
    CHECK_EQ(r.last().price, 998'00);
    CHECK_EQ(ex.quote(0).bids[0].qty, 10u);
    NewOrder ioc = mkt(4, B, 5); ioc.validity = Validity::IOC;
    r.clear();
    ex.new_order(ioc);            // IOC market: nothing to buy -> cancelled, never passivated
    CHECK_EQ(r.last().type, EventType::Cancelled);
}

// ======================================================= STP and DQ

TEST(nse_self_trade_prevention_by_client) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    ex.new_order(lim(1, S, 1000'00, 10, 42));
    ex.new_order(lim(2, S, 1000'00, 10, 43));
    r.clear();
    ex.new_order(lim(3, B, 1000'00, 10, 42));  // default: cancel the passive (#1), trade with #2
    CHECK_EQ(r.ev[1].id, 1u);
    CHECK_EQ(r.ev[1].reason, RejectReason::SelfTrade);
    CHECK_EQ(r.of(EventType::Trade)[0].counter_id, 2u);
}

TEST(nse_disclosed_quantity_hidden_from_depth) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    NewOrder o = lim(1, S, 1000'00, 1000);
    o.disclosed = 100;
    ex.new_order(o);
    Quote q = ex.quote(0);
    CHECK_EQ(q.asks[0].qty, 100u);
    CHECK_EQ(q.total_sell_qty, 100u);
    ex.new_order(lim(2, B, 1000'00, 350));
    q = ex.quote(0);
    CHECK_EQ(q.volume, 350u);
    CHECK_EQ(q.asks[0].qty, 50u);  // 4th slice partly consumed
}

// ======================================================= pre-open call auction

TEST(nse_pre_open_session_rules) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    CHECK(ex.begin_pre_open());
    ex.new_order(lim(1, B, 1000'00, 10));
    ex.new_order(mkt(2, S, 5));
    ex.new_order(stop(3, B, 1001'00, 1002'00, 5));
    NewOrder ioc = lim(4, B, 1000'00, 5); ioc.validity = Validity::IOC;
    ex.new_order(ioc);
    NewOrder dq = lim(5, B, 1000'00, 100); dq.disclosed = 50;
    ex.new_order(dq);
    CHECK_EQ(r.ev[2].reason, RejectReason::NotAllowedInSession);
    CHECK_EQ(r.ev[3].reason, RejectReason::NotAllowedInSession);
    CHECK_EQ(r.ev[4].reason, RejectReason::NotAllowedInSession);
    CHECK(ex.end_market_order_entry());              // 9:05
    r.clear();
    ex.new_order(mkt(6, S, 5));                      // market orders no longer accepted
    ex.cancel(0, 2);                                 // ...nor cancellable
    ex.modify(0, 1, 1000'50, 0, 20);                 // limit orders still modifiable
    CHECK_EQ(r.ev[0].reason, RejectReason::NotAllowedInSession);
    CHECK_EQ(r.ev[1].reason, RejectReason::NotAllowedInSession);
    CHECK_EQ(r.ev[2].type, EventType::Modified);
    CHECK(ex.close_pre_open_entry());                // random closure
    r.clear();
    ex.new_order(lim(7, B, 1000'00, 1));
    ex.cancel(0, 1);
    CHECK_EQ(r.ev[0].reason, RejectReason::SessionClosed);
    CHECK_EQ(r.ev[1].reason, RejectReason::SessionClosed);
    CHECK(!ex.open_continuous());                    // must run the auction first
    CHECK(ex.run_opening_auction());
    CHECK(ex.open_continuous());
}

TEST(nse_auction_max_volume_then_carry_forward) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    ex.begin_pre_open();
    // Demand/supply schedule (prices in Rs):  buys 1002x30, 1001x20, 1000x50 ; sells 999x40, 1000x30, 1001x60
    ex.new_order(lim(1, B, 1002'00, 30));
    ex.new_order(lim(2, B, 1001'00, 20));
    ex.new_order(lim(3, B, 1000'00, 50));
    ex.new_order(lim(4, S, 999'00, 40));
    ex.new_order(lim(5, S, 1000'00, 30));
    ex.new_order(lim(6, S, 1001'00, 60));
    ex.new_order(mkt(7, B, 10));
    //  P=999 : D=110 S=40  -> 40     P=1000: D=110 S=70  -> 70
    //  P=1001: D=60  S=130 -> 60     P=1002: D=40  S=130 -> 40      => EP = 1000.00, 70 shares
    Quote q = ex.quote(0);
    CHECK(q.indicative_found);
    CHECK_EQ(q.indicative_price, 1000'00);
    CHECK_EQ(q.indicative_qty, 70u);
    ex.close_pre_open_entry();
    r.clear();
    ex.run_opening_auction();
    auto t = r.of(EventType::AuctionTrade);
    std::uint64_t vol = 0;
    for (auto& e : t) { vol += e.qty; CHECK_EQ(e.price, 1000'00); }
    CHECK_EQ(vol, 70u);
    CHECK_EQ(t[0].id, 7u);  // market order matched first
    ex.open_continuous();
    q = ex.quote(0);
    CHECK_EQ(q.open, 1000'00);
    CHECK_EQ(q.ltp, 1000'00);
    // Leftovers carried forward: buy #3 (40 @1000), sell #6 (60 @1001)
    CHECK_EQ(*ex.best_bid(0), 1000'00);
    CHECK_EQ(*ex.best_ask(0), 1001'00);
    CHECK_EQ(q.bids[0].qty, 40u);
    CHECK_EQ(q.asks[0].qty, 60u);
}

TEST(nse_auction_tie_breaks_and_edge_cases) {
    {   // equal volume and imbalance at 1000 and 1010 -> closest to previous close (1008)
        Rec r;
        Exchange<Rec> ex(one(1008'00), r);
        ex.begin_pre_open();
        ex.new_order(lim(1, B, 1010'00, 10));
        ex.new_order(lim(2, S, 1000'00, 10));
        CHECK_EQ(ex.quote(0).indicative_price, 1010'00);
    }
    {   // only market orders on both sides -> previous close
        Rec r;
        Exchange<Rec> ex(one(1000'00), r);
        ex.begin_pre_open();
        ex.new_order(mkt(1, B, 10));
        ex.new_order(mkt(2, S, 4));
        ex.close_pre_open_entry();
        ex.run_opening_auction();
        ex.open_continuous();
        Quote q = ex.quote(0);
        CHECK_EQ(q.open, 1000'00);
        CHECK_EQ(q.volume, 4u);
        CHECK_EQ(*ex.best_bid(0), 1000'00);  // unmatched market buy carried as a limit at EP
        CHECK_EQ(r.of(EventType::Modified).back().reason, RejectReason::MarketToLimit);
    }
    {   // no overlap -> no price discovered; open comes from the first continuous trade
        Rec r;
        Exchange<Rec> ex(one(1000'00), r);
        ex.begin_pre_open();
        ex.new_order(lim(1, B, 990'00, 10));
        ex.new_order(lim(2, S, 1010'00, 10));
        CHECK(!ex.quote(0).indicative_found);
        ex.close_pre_open_entry();
        ex.run_opening_auction();
        ex.open_continuous();
        CHECK_EQ(ex.quote(0).open, 0);
        ex.new_order(lim(3, B, 1010'00, 1));
        CHECK_EQ(ex.quote(0).open, 1010'00);
    }
}

// Brute-force oracle for the equilibrium price: evaluate every candidate price directly.
TEST(nse_auction_equilibrium_matches_brute_force) {
    std::mt19937_64 rng(5);
    for (int round = 0; round < 400; ++round) {
        AuctionIndex idx(512);
        AuctionBook book(0, 256, idx);
        struct O { bool buy, market; Price p; Qty q; };
        std::vector<O> os;
        const int n = 1 + static_cast<int>(rng() % 40);
        for (int i = 0; i < n; ++i) {
            AuctionOrder a;
            a.id = static_cast<OrderId>(i + 1);
            a.side = (rng() & 1) ? B : S;
            a.market = rng() % 8 == 0;
            a.price = 100 + static_cast<Price>(rng() % 15);
            a.qty = 1 + static_cast<Qty>(rng() % 50);
            book.add(a);
            os.push_back({a.side == B, a.market, a.price, a.qty});
        }
        const Price ref = 100 + static_cast<Price>(rng() % 15);
        const Equilibrium eq = book.equilibrium(ref);

        bool found = false;
        Price bp = 0;
        std::uint64_t bq = 0, bimb = 0;
        Price bdist = 0;
        bool any_limit = false;
        std::uint64_t mb = 0, ms = 0;
        for (auto& o : os) {
            if (!o.market) any_limit = true;
            else (o.buy ? mb : ms) += o.q;
        }
        for (Price p = 100; p <= 114; ++p) {
            bool is_cand = false;
            for (auto& o : os) is_cand |= (!o.market && o.p == p);
            if (!is_cand) continue;
            std::uint64_t d = 0, s = 0;
            for (auto& o : os) {
                if (o.buy && (o.market || o.p >= p)) d += o.q;
                if (!o.buy && (o.market || o.p <= p)) s += o.q;
            }
            const std::uint64_t tr = std::min(d, s), imb = d > s ? d - s : s - d;
            const Price dist = p > ref ? p - ref : ref - p;
            if (!found || tr > bq || (tr == bq && (imb < bimb || (imb == bimb && dist < bdist)))) {
                found = true; bp = p; bq = tr; bimb = imb; bdist = dist;
            }
        }
        if (!any_limit) { found = mb > 0 && ms > 0; bp = ref; bq = std::min(mb, ms); }
        if (bq == 0) found = false;
        CHECK_EQ(eq.found, found);
        if (found && eq.found) {
            CHECK_EQ(eq.price, bp);
            CHECK_EQ(eq.qty, bq);
        }
    }
}

// ======================================================= market data & close

TEST(nse_quote_ohlc_vwap_depth) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    ex.new_order(lim(1, S, 1001'00, 10));
    ex.new_order(lim(2, S, 1003'00, 10));
    ex.new_order(lim(3, B, 1003'00, 15));  // 10 @1001, 5 @1003
    for (OrderId i = 0; i < 7; ++i) ex.new_order(lim(10 + i, B, 990'00 + static_cast<Paise>(i) * 100, 1));
    const Quote q = ex.quote(0);
    CHECK_EQ(q.ltp, 1003'00);
    CHECK_EQ(q.open, 1001'00);
    CHECK_EQ(q.high, 1003'00);
    CHECK_EQ(q.low, 1001'00);
    CHECK_EQ(q.volume, 15u);
    CHECK(q.avg_price > 1001'66 && q.avg_price < 1001'67);  // (10*1001 + 5*1003) / 15
    CHECK_EQ(q.bid_levels, 5);                               // top 5 of 7 levels
    CHECK_EQ(q.bids[0].price, 996'00);
    CHECK_EQ(q.total_buy_qty, 7u);
    CHECK_EQ(q.asks[0].price, 1003'00);
    CHECK_EQ(q.lower_circuit, 900'00);
    CHECK_EQ(q.upper_circuit, 1100'00);
}

TEST(nse_close_expires_day_orders) {
    Rec r;
    Exchange<Rec> ex(one(), r);
    open_without_preopen(ex);
    OrderId next = 100;
    set_ltp(ex, 1000'00, next);
    ex.new_order(lim(1, B, 995'00, 10));
    ex.new_order(stop(2, S, 990'00, 985'00, 10));
    CHECK_EQ(ex.open_orders(0), 2u);
    r.clear();
    CHECK(ex.close_market());
    CHECK_EQ(r.of(EventType::Cancelled).size(), 2u);
    for (auto& e : r.ev) CHECK_EQ(e.reason, RejectReason::EndOfDay);
    CHECK_EQ(ex.open_orders(0), 0u);
    CHECK_EQ(ex.quote(0).close, 1000'00);
    ex.new_order(lim(3, B, 995'00, 10));
    CHECK_EQ(r.last().reason, RejectReason::SessionClosed);
}

// ======================================================= whole-exchange fuzz

namespace {
struct Invariants {
    const Exchange<Invariants>* ex = nullptr;
    std::uint64_t trades = 0, bad_px = 0;
    void on_event(const ExecReport& e) {
        if (e.type != EventType::Trade && e.type != EventType::AuctionTrade) return;
        ++trades;
        const Bands& b = ex->bands(e.instrument);
        if (e.price % b.tick != 0 || e.price < b.lower || e.price > b.upper) ++bad_px;
    }
};

using testfx::random_day;
using testfx::three;
}  // namespace

TEST(nse_exchange_fuzz_invariants_and_zero_alloc) {
    const ExchangeConfig cfg = three();
    for (std::uint64_t seed : {1ull, 2ull, 3ull}) {
        const auto cmds = random_day(seed, 200'000, cfg);
        Invariants inv;
        Exchange<Invariants> ex(cfg, inv);
        inv.ex = &ex;
        std::uint64_t allocs = 0;
        std::size_t crossed = 0;
        for (const Command& c : cmds) {
            const std::uint64_t before = support::allocation_count();
            ex.handle(c);
            allocs += support::allocation_count() - before;
            for (std::uint32_t i = 0; i < ex.instrument_count(); ++i) {
                const auto bb = ex.best_bid(i), ba = ex.best_ask(i);
                if (bb && ba && *bb >= *ba) ++crossed;
            }
        }
        CHECK_EQ(crossed, 0u);       // book never left crossed (incl. after auction carry-forward)
        CHECK_EQ(inv.bad_px, 0u);    // every trade on-tick and inside the price band
        CHECK(inv.trades > 10'000);
        CHECK_EQ(allocs, 0u);        // whole trading day, all features: zero heap allocations
        CHECK_EQ(ex.session(), Session::PostClose);
        for (std::uint32_t i = 0; i < ex.instrument_count(); ++i) CHECK_EQ(ex.open_orders(i), 0u);  // DAY orders expired
    }
}

TEST(nse_threaded_exchange_engine_matches_direct) {
    const ExchangeConfig cfg = three();
    const auto cmds = random_day(77, 100'000, cfg);
    Rec direct;
    {
        Exchange<Rec> ex(cfg, direct);
        for (const Command& c : cmds) ex.handle(c);
    }
    // Round-trip every command through the binary wire protocol as well.
    std::vector<std::byte> wire;
    for (const Command& c : cmds) wire::encode(wire, c);
    auto eng = std::make_unique<ExchangeEngine<1024, 8192>>(cfg);
    std::thread t([&] { eng->run(-1); });
    std::vector<ExecReport> got;
    auto drain = [&] { return eng->outbound().drain([&](const ExecReport& e) { got.push_back(e); }, 1024); };
    std::size_t off = 0;
    while (off < wire.size()) {
        const bool ok = eng->inbound().try_push_with([&](Command& slot) noexcept {
            slot = Command{};
            const auto r = wire::decode(wire.data() + off, wire.size() - off, slot);
            if (r.status != wire::DecodeStatus::Ok) return false;
            off += r.consumed;
            return true;
        });
        if (!ok) drain();
    }
    Command stop_cmd{};
    stop_cmd.type = Command::Type::Stop;
    while (!eng->inbound().try_push(stop_cmd)) drain();
    while (!eng->finished()) drain();
    t.join();
    while (drain() > 0) {}
    CHECK_EQ(got.size(), direct.ev.size());
    CHECK(std::equal(got.begin(), got.end(), direct.ev.begin(), direct.ev.end()));
}
