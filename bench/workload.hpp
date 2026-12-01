#pragma once
// Synthetic but realistic order flow.
//
// Shape (roughly what a liquid instrument's feed looks like):
//   * a mid price doing a slow random walk
//   * most adds are passive, clustered within a few ticks of the touch (geometric decay)
//   * ~30-35% of messages are cancels (real feeds are cancel-heavy)
//   * a minority of aggressive limits / IOCs / market orders that actually trade
//   * modifies split between size-reductions (keep priority) and re-prices
//
// The generator runs a real OrderBook while generating, so cancels/modifies
// target orders that are actually resting at that point (no "unknown order"
// noise inflating the numbers).

#include <algorithm>
#include <cstdint>
#include <random>
#include <unordered_map>
#include <vector>

#include "meridian/order_book.hpp"
#include "meridian/protocol.hpp"

namespace meridian::bench {

struct WorkloadConfig {
    std::size_t num_commands = 2'000'000;
    std::uint64_t seed = 42;
    Price start_mid = 100'000;
    std::size_t target_live_orders = 20'000;
};

struct WorkloadStats {
    std::size_t adds = 0, aggressive = 0, market = 0, ioc = 0, cancels = 0, modifies = 0, trades = 0;
    std::size_t max_live = 0;
};

inline std::vector<Command> generate_workload(const WorkloadConfig& wc, const BookConfig& bc, WorkloadStats& st) {
    struct GenListener {
        std::vector<OrderId>* filled;
        std::size_t* trades;
        void on_event(const ExecReport& e) {
            if (e.type == EventType::Trade) {
                ++*trades;
                if (e.counter_leaves == 0) filled->push_back(e.counter_id);
            } else if (e.type == EventType::Cancelled) {
                filled->push_back(e.id);  // incl. resting orders removed by self-trade prevention
            }
        }
    };
    std::vector<OrderId> filled;
    GenListener gl{&filled, &st.trades};
    OrderBook book(bc, gl);

    std::vector<OrderId> live;
    std::unordered_map<OrderId, std::size_t> pos;
    auto live_add = [&](OrderId id) {
        if (pos.count(id)) return;
        pos[id] = live.size();
        live.push_back(id);
    };
    auto live_remove = [&](OrderId id) {
        auto it = pos.find(id);
        if (it == pos.end()) return;
        const std::size_t i = it->second;
        live[i] = live.back();
        pos[live[i]] = i;
        live.pop_back();
        pos.erase(id);
    };

    std::mt19937_64 rng(wc.seed);
    std::uniform_real_distribution<double> U(0.0, 1.0);
    std::geometric_distribution<int> offset_dist(0.12);
    Price mid = wc.start_mid;
    OrderId next_id = 1;

    std::vector<Command> out;
    out.reserve(wc.num_commands);

    while (out.size() < wc.num_commands) {
        if (U(rng) < 0.05) mid += (rng() & 1) ? 1 : -1;
        mid = std::clamp<Price>(mid, bc.min_price + 1000, bc.max_price - 1000);

        Command c{};
        c.side = (rng() & 1) ? Side::Buy : Side::Sell;
        c.trader = static_cast<TraderId>(rng() % 64);
        const double p = U(rng);
        const bool want_cancel = live.size() > wc.target_live_orders;

        if (!live.empty() && (want_cancel || (p >= 0.55 && p < 0.85))) {
            c.type = Command::Type::Cancel;
            c.id = live[rng() % live.size()];
            ++st.cancels;
        } else if (!live.empty() && p >= 0.85) {
            c.type = Command::Type::Modify;
            c.id = live[rng() % live.size()];
            const Order* o = book.find(c.id);
            if (U(rng) < 0.5 && o->qty > 1) {
                c.price = o->price;
                c.qty = 1 + static_cast<Qty>(rng() % (o->qty - 1));  // size-down, keeps priority
            } else {
                c.price = o->price + static_cast<Price>(rng() % 5) - 2;
                c.qty = 1 + static_cast<Qty>(rng() % 100);
            }
            ++st.modifies;
        } else {
            c.type = Command::Type::Add;
            c.id = next_id++;
            const Price off = 1 + std::min(49, offset_dist(rng));
            if (p < 0.50 || live.empty() || p >= 0.55) {  // passive
                c.ord_type = OrderType::Limit;
                c.price = c.side == Side::Buy ? mid - off : mid + off;
                c.qty = 1 + static_cast<Qty>(rng() % 100);
                ++st.adds;
            } else if (p < 0.53) {  // aggressive limit through the touch
                c.ord_type = OrderType::Limit;
                const Price thru = static_cast<Price>(rng() % 3);
                c.price = c.side == Side::Buy ? mid + thru : mid - thru;
                c.qty = 1 + static_cast<Qty>(rng() % 300);
                ++st.aggressive;
            } else if (p < 0.535) {
                c.ord_type = OrderType::Market;
                c.price = 0;
                c.qty = 1 + static_cast<Qty>(rng() % 300);
                ++st.market;
            } else {
                c.ord_type = OrderType::IOC;
                c.price = c.side == Side::Buy ? mid + 1 : mid - 1;
                c.qty = 1 + static_cast<Qty>(rng() % 200);
                ++st.ioc;
            }
        }

        filled.clear();
        switch (c.type) {
            case Command::Type::Add:    book.add(c.id, c.side, c.ord_type, c.price, c.qty, c.trader); break;
            case Command::Type::Cancel: book.cancel(c.id); break;
            case Command::Type::Modify: book.modify(c.id, c.price, c.qty); break;
            default:                    break;
        }
        for (OrderId id : filled) live_remove(id);
        if (book.find(c.id)) live_add(c.id); else live_remove(c.id);
        st.max_live = std::max(st.max_live, live.size());
        out.push_back(c);
    }
    return out;
}

}  // namespace meridian::bench
