// A scripted NSE-style trading day on the Meridian exchange:
// pre-open call auction -> opening price -> continuous trading with SL, SL-M,
// disclosed quantity, self-trade prevention, market-order protection -> close.
//
// Prints a market-depth window in the layout retail broker terminals use.
// All prices and orders are SIMULATED.

#include <cstdio>
#include <string>
#include <vector>

#include "meridian/nse/exchange.hpp"

using namespace meridian;
using namespace meridian::nse;

namespace {

std::vector<std::string> g_symbols;

std::string rs(Paise p) { return format_rupees(p); }

struct Printer {
    bool quiet = false;
    void on_event(const ExecReport& e) {
        if (quiet) return;
        const char* sym = e.instrument < g_symbols.size() ? g_symbols[e.instrument].c_str() : "?";
        const unsigned long long id = e.id, cid = e.counter_id;
        switch (e.type) {
            case EventType::Trade:
                std::printf("    TRADE         %-9s #%-3llu x #%-3llu %-4s %5u @ %s\n", sym, id, cid, to_string(e.side), e.qty,
                            rs(e.price).c_str());
                break;
            case EventType::AuctionTrade:
                std::printf("    AUCTION TRADE %-9s buy #%-3llu sell #%-3llu %5u @ %s\n", sym, id, cid, e.qty,
                            rs(e.price).c_str());
                break;
            case EventType::Rejected:
                std::printf("    REJECTED      %-9s #%-3llu %s\n", sym, id, to_string(e.reason));
                break;
            default:
                std::printf("    %-13s %-9s #%-3llu %-4s %5u @ %s%s%s\n", to_string(e.type), sym, id, to_string(e.side), e.qty,
                            e.price ? rs(e.price).c_str() : "MKT", e.reason != RejectReason::None ? "  " : "",
                            e.reason != RejectReason::None ? to_string(e.reason) : "");
        }
    }
};

std::string with_commas(std::uint64_t v) {
    std::string s = std::to_string(v);
    for (int i = static_cast<int>(s.size()) - 3; i > 0; i -= 3) s.insert(static_cast<std::size_t>(i), ",");
    return s;
}

template <class Ex>
void depth(const Ex& ex, std::uint32_t id) {
    const Quote q = ex.quote(id);
    const Paise ref = q.ltp ? q.ltp : q.prev_close;
    const Paise chg = q.ltp ? q.ltp - q.prev_close : 0;
    const double pct = 100.0 * static_cast<double>(chg) / static_cast<double>(q.prev_close);
    std::printf("\n  %-10s NSE   ₹%s  %s%s (%+.2f%%)        [%s]\n", ex.spec(id).symbol.c_str(), rs(ref).c_str(),
                chg >= 0 ? "+" : "", rs(chg).c_str(), pct, to_string(q.session));
    if (q.session == Session::PreOpen || q.session == Session::PreOpenLimitOnly || q.session == Session::PreOpenFrozen) {
        std::printf("  Indicative open: %s   matchable qty: %s   total buy %s / total sell %s\n",
                    q.indicative_found ? rs(q.indicative_price).c_str() : "--", with_commas(q.indicative_qty).c_str(),
                    with_commas(q.total_buy_qty).c_str(), with_commas(q.total_sell_qty).c_str());
        return;
    }
    std::printf("  ┌─────────────────────────────────┬─────────────────────────────────┐\n");
    std::printf("  │ BID          ORDERS        QTY  │ OFFER        ORDERS        QTY  │\n");
    for (int i = 0; i < 5; ++i) {
        char l[64] = "", r[64] = "";
        if (i < q.bid_levels)
            std::snprintf(l, sizeof l, "%-12s %6u %10s", rs(q.bids[i].price).c_str(), q.bids[i].orders,
                          with_commas(q.bids[i].qty).c_str());
        if (i < q.ask_levels)
            std::snprintf(r, sizeof r, "%-12s %6u %10s", rs(q.asks[i].price).c_str(), q.asks[i].orders,
                          with_commas(q.asks[i].qty).c_str());
        std::printf("  │ %-31s │ %-31s │\n", l, r);
    }
    std::printf("  │ Total %25s │ Total %25s │\n", with_commas(q.total_buy_qty).c_str(), with_commas(q.total_sell_qty).c_str());
    std::printf("  └─────────────────────────────────┴─────────────────────────────────┘\n");
    std::printf("  Open %s  High %s  Low %s  Prev. close %s  Avg. price %s\n", q.open ? rs(q.open).c_str() : "--",
                q.high ? rs(q.high).c_str() : "--", q.low ? rs(q.low).c_str() : "--", rs(q.prev_close).c_str(),
                q.volume ? rs(static_cast<Paise>(q.avg_price + 0.5)).c_str() : "--");
    std::printf("  Volume %s  LTQ %u  Lower circuit %s  Upper circuit %s  Tick %s\n", with_commas(q.volume).c_str(),
                q.last_qty, rs(q.lower_circuit).c_str(), rs(q.upper_circuit).c_str(), rs(q.tick).c_str());
}

NewOrder lim(OrderId id, std::uint32_t inst, Side s, Paise px, Qty q, TraderId client = 0) {
    NewOrder o;
    o.id = id; o.instrument = inst; o.side = s; o.price = px; o.qty = q; o.client = client;
    return o;
}

void banner(const char* t) { std::printf("\n══ %s\n", t); }

}  // namespace

int main() {
    ExchangeConfig cfg;
    InstrumentSpec rel;  rel.symbol = "RELIANCE";  rel.prev_close = 1400'00; rel.band_pct = 20;
    InstrumentSpec infy; infy.symbol = "INFY";     infy.prev_close = 1520'00; infy.band_pct = 20;
    InstrumentSpec tata; tata.symbol = "TATASTEEL"; tata.prev_close = 168'40; tata.band_pct = 20;
    cfg.instruments = {rel, infy, tata};
    cfg.max_orders = 100'000;
    cfg.max_stop_orders = 10'000;
    cfg.max_auction_orders = 10'000;
    for (auto& s : cfg.instruments) g_symbols.push_back(s.symbol);

    Printer out;
    Exchange<Printer> ex(cfg, out);
    const std::uint32_t R = 0, T = 2;
    std::puts("Meridian · NSE-style exchange simulation (all data simulated)");
    for (std::uint32_t i = 0; i < ex.instrument_count(); ++i) {
        const Bands b = ex.bands(i);
        std::printf("  %-10s prev close %8s  tick %s  band %s - %s\n", ex.spec(i).symbol.c_str(),
                    rs(ex.spec(i).prev_close).c_str(), rs(b.tick).c_str(), rs(b.lower).c_str(), rs(b.upper).c_str());
    }

    banner("09:00  Pre-open order entry (market + limit). Orders are collected, nothing trades yet.");
    ex.begin_pre_open();
    ex.new_order(lim(1, R, Side::Buy, 1405'00, 300));
    ex.new_order(lim(2, R, Side::Buy, 1402'00, 200));
    ex.new_order(lim(3, R, Side::Buy, 1398'00, 500));
    ex.new_order(lim(4, R, Side::Sell, 1396'00, 250));
    ex.new_order(lim(5, R, Side::Sell, 1401'00, 300));
    ex.new_order(lim(6, R, Side::Sell, 1406'00, 400));
    NewOrder m = lim(7, R, Side::Buy, 0, 100);
    m.type = OrderType::Market;
    ex.new_order(m);
    depth(ex, R);

    banner("09:05  Limit-only window: a market order is now refused; a SL order is never allowed in pre-open");
    ex.end_market_order_entry();
    NewOrder m2 = m; m2.id = 8;
    ex.new_order(m2);
    NewOrder sl = lim(9, R, Side::Sell, 1390'00, 50); sl.type = OrderType::StopLimit; sl.trigger = 1395'00;
    ex.new_order(sl);
    ex.new_order(lim(10, R, Side::Sell, 1399'00, 150));
    depth(ex, R);

    banner("09:08  Random closure -> 09:10 call auction: one equilibrium price = the opening price");
    ex.close_pre_open_entry();
    ex.run_opening_auction();
    banner("09:15  Normal market opens. Unmatched pre-open orders carried over with their time priority");
    ex.open_continuous();
    depth(ex, R);

    banner("Stop-loss: SL sell 200 (trigger 1,398.00, limit 1,395.00) and SL-M sell 100 (trigger 1,397.00)");
    NewOrder s1 = lim(20, R, Side::Sell, 1395'00, 200); s1.type = OrderType::StopLimit;  s1.trigger = 1398'00;
    NewOrder s2 = lim(21, R, Side::Sell, 0, 100);       s2.type = OrderType::StopMarket; s2.trigger = 1397'00;
    ex.new_order(s1);
    ex.new_order(s2);
    ex.new_order(lim(22, R, Side::Buy, 1397'00, 400));
    ex.new_order(lim(23, R, Side::Buy, 1396'50, 300));
    banner("A seller hits the 1,398 bid -> LTP 1,398 fires SL #20 -> it sells down to 1,397 -> fires SL-M #21 (cascade)");
    ex.new_order(lim(24, R, Side::Sell, 1398'00, 500));
    depth(ex, R);

    banner("Disclosed quantity: buy 5,000 showing only 500 at a time (depth shows 500)");
    NewOrder ice = lim(30, R, Side::Buy, 1396'00, 5000);
    ice.disclosed = 500;
    ex.new_order(ice);
    depth(ex, R);

    banner("Self-trade prevention: client 77 rests a sell, then sends a crossing buy -> passive order cancelled");
    ex.new_order(lim(40, R, Side::Sell, 1399'50, 100, 77));
    ex.new_order(lim(41, R, Side::Buy, 1399'50, 100, 77));

    banner("Market Price Protection: market buy 2,000 with thin offers -> fills inside +5% of LTP, rest becomes a limit");
    NewOrder mb = lim(50, R, Side::Buy, 0, 2000);
    mb.type = OrderType::Market;
    ex.new_order(mb);
    depth(ex, R);

    banner("Validation examples");
    ex.new_order(lim(60, R, Side::Buy, 1400'03, 10));    // tick is 0.10
    ex.new_order(lim(61, R, Side::Buy, 1700'00, 10));    // above upper circuit
    ex.new_order(lim(62, T, Side::Buy, 168'43, 10));     // TATASTEEL tick is 0.01: accepted
    NewOrder bad_dq = lim(63, R, Side::Buy, 1390'00, 1000); bad_dq.disclosed = 50;  // < 10%
    ex.new_order(bad_dq);

    banner("15:30  Close: all open DAY orders and pending stops expire");
    out.quiet = true;
    ex.close_market();
    out.quiet = false;
    std::size_t open = 0;
    for (std::uint32_t i = 0; i < ex.instrument_count(); ++i) open += ex.open_orders(i);
    const Quote q = ex.quote(R);
    std::printf("  RELIANCE close %s | volume %s | open orders left on the exchange: %zu\n", rs(q.close).c_str(),
                with_commas(q.volume).c_str(), open);
    return 0;
}
