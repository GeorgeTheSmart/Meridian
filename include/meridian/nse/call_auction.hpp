#pragma once
// NSE pre-open call auction (revised framework effective 7 Sep 2026).
//
// During order entry, orders are only *collected* (the book may be crossed), and an
// indicative equilibrium price is published. At auction time one Equilibrium Price
// (EP) is chosen and becomes the day's opening price:
//   1. the price with the maximum tradable quantity  min(demand(P), supply(P))
//   2. tie -> minimum order imbalance |demand - supply|
//   3. tie -> closest to the previous close (NSE also lists a "market pressure" step;
//      its exact definition is not public, so it is not modelled)
//   4. tie -> lower price (deterministic; documented choice)
//   demand(P) = market buys + limit buys priced >= P
//   supply(P) = market sells + limit sells priced <= P
//   Only market orders on both sides -> EP = previous close.
//
// Matching at EP follows NSE's sequence: market vs market (time priority), then
// remaining market orders vs limit orders, then limit vs limit by price-time. That is
// exactly what pairing two queues sorted [markets by time] ++ [limits by price, time]
// produces. Unmatched limit orders carry forward to the continuous session with their
// original time priority; unmatched market orders carry forward as limits at EP.
//
// All storage is reserved at construction; std::sort is in-place, so the auction
// performs no heap allocations either.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "meridian/flat_hash_map.hpp"
#include "meridian/types.hpp"

namespace meridian::nse {

struct AuctionOrder {
    OrderId  id = 0;
    Price    price = 0;     // ticks (ignored for market orders)
    Qty      qty = 0;
    Qty      filled = 0;
    TraderId client = 0;
    std::uint64_t seq = 0;  // time priority
    Side     side = Side::Buy;
    bool     market = false;
    bool     live = true;
    StpMode  stp = StpMode::CancelPassive;
    [[nodiscard]] Qty open() const noexcept { return qty - filled; }
};

struct AuctionRef {
    std::uint32_t instrument = 0;
    std::uint32_t slot = 0;
};
using AuctionIndex = FlatHashMap<AuctionRef>;

struct Equilibrium {
    bool found = false;
    Price price = 0;              // ticks
    std::uint64_t qty = 0;        // tradable quantity at price
    std::uint64_t imbalance = 0;
};

class AuctionBook {
    struct PQ {
        Price p;
        std::uint64_t q;
    };

public:
    AuctionBook(std::uint32_t instrument, std::size_t capacity, AuctionIndex& index)
        : instrument_(instrument), capacity_(capacity), index_(index) {
        orders_.reserve(capacity);
        buys_.reserve(capacity);
        sells_.reserve(capacity);
        cands_.reserve(capacity);
        idx_a_.reserve(capacity);
        idx_b_.reserve(capacity);
    }

    // false if this instrument's pre-open capacity is exhausted.
    bool add(AuctionOrder o) {
        if (orders_.size() >= capacity_) [[unlikely]] return false;
        o.seq = ++seq_;
        o.filled = 0;
        o.live = true;
        const auto slot = static_cast<std::uint32_t>(orders_.size());
        orders_.push_back(o);
        index_.insert(o.id, AuctionRef{instrument_, slot});
        return true;
    }

    [[nodiscard]] AuctionOrder* find(OrderId id) noexcept {
        const AuctionRef* r = index_.find(id);
        return (r && r->instrument == instrument_) ? &orders_[r->slot] : nullptr;
    }

    void cancel(AuctionOrder* o) noexcept {
        o->live = false;
        index_.erase(o->id);
    }

    // Price change or size increase loses time priority; pure size reduction keeps it.
    void modify(AuctionOrder* o, Price price, Qty qty) noexcept {
        const bool keep = (o->market || price == o->price) && qty <= o->qty;
        if (!o->market) o->price = price;
        o->qty = qty;
        if (!keep) o->seq = ++seq_;
    }

    [[nodiscard]] Equilibrium equilibrium(Price reference) const {
        std::uint64_t mb = 0, ms = 0, buy_lim_total = 0;
        buys_.clear();
        sells_.clear();
        cands_.clear();
        for (const AuctionOrder& o : orders_) {
            if (!o.live || o.open() == 0) continue;
            if (o.market) {
                (o.side == Side::Buy ? mb : ms) += o.open();
            } else {
                (o.side == Side::Buy ? buys_ : sells_).push_back({o.price, o.open()});
                if (o.side == Side::Buy) buy_lim_total += o.open();
                cands_.push_back(o.price);
            }
        }
        if (cands_.empty()) {
            if (mb > 0 && ms > 0) return {true, reference, std::min(mb, ms), mb > ms ? mb - ms : ms - mb};
            return {};
        }
        auto by_price = [](const PQ& a, const PQ& b) { return a.p < b.p; };
        std::sort(buys_.begin(), buys_.end(), by_price);
        std::sort(sells_.begin(), sells_.end(), by_price);
        std::sort(cands_.begin(), cands_.end());
        cands_.erase(std::unique(cands_.begin(), cands_.end()), cands_.end());

        Equilibrium best;
        Price best_dist = 0;
        std::size_t bi = 0, si = 0;
        std::uint64_t buy_below = 0, sell_upto = 0;
        for (const Price p : cands_) {
            while (bi < buys_.size() && buys_[bi].p < p) buy_below += buys_[bi++].q;
            while (si < sells_.size() && sells_[si].p <= p) sell_upto += sells_[si++].q;
            const std::uint64_t d = mb + buy_lim_total - buy_below;
            const std::uint64_t s = ms + sell_upto;
            const std::uint64_t tr = std::min(d, s);
            const std::uint64_t imb = d > s ? d - s : s - d;
            const Price dist = p > reference ? p - reference : reference - p;
            const bool better = !best.found || tr > best.qty ||
                                (tr == best.qty && (imb < best.imbalance ||
                                                    (imb == best.imbalance && dist < best_dist)));
            // Ascending sweep: on a full tie the earlier (lower) price is kept.
            if (better) {
                best = {true, p, tr, imb};
                best_dist = dist;
            }
        }
        if (best.qty == 0) return {};
        return best;
    }

    // Execute the auction at `eq`: on_trade(const AuctionOrder& buy, const AuctionOrder& sell, Qty).
    template <class F>
    void match(const Equilibrium& eq, F&& on_trade) {
        if (!eq.found) return;
        idx_a_.clear();
        idx_b_.clear();
        for (std::uint32_t i = 0; i < orders_.size(); ++i) {
            const AuctionOrder& o = orders_[i];
            if (!o.live || o.open() == 0) continue;
            if (o.side == Side::Buy && (o.market || o.price >= eq.price)) idx_a_.push_back(i);
            if (o.side == Side::Sell && (o.market || o.price <= eq.price)) idx_b_.push_back(i);
        }
        auto prio = [&](bool buy) {
            return [&, buy](std::uint32_t x, std::uint32_t y) {
                const AuctionOrder& a = orders_[x];
                const AuctionOrder& b = orders_[y];
                if (a.market != b.market) return a.market;            // market orders first
                if (!a.market && a.price != b.price) return buy ? a.price > b.price : a.price < b.price;
                return a.seq < b.seq;                                  // then time
            };
        };
        std::sort(idx_a_.begin(), idx_a_.end(), prio(true));
        std::sort(idx_b_.begin(), idx_b_.end(), prio(false));

        std::uint64_t left = eq.qty;
        std::size_t i = 0, j = 0;
        while (left > 0 && i < idx_a_.size() && j < idx_b_.size()) {
            AuctionOrder& b = orders_[idx_a_[i]];
            AuctionOrder& s = orders_[idx_b_[j]];
            const Qty f = static_cast<Qty>(std::min<std::uint64_t>({b.open(), s.open(), left}));
            b.filled += f;
            s.filled += f;
            left -= f;
            on_trade(static_cast<const AuctionOrder&>(b), static_cast<const AuctionOrder&>(s), f);
            if (b.open() == 0) ++i;
            if (s.open() == 0) ++j;
        }
    }

    // Live orders with open quantity, in original time priority: f(const AuctionOrder&).
    template <class F>
    void for_each_open_by_time(F&& f) {
        idx_a_.clear();
        for (std::uint32_t i = 0; i < orders_.size(); ++i)
            if (orders_[i].live && orders_[i].open() > 0) idx_a_.push_back(i);
        std::sort(idx_a_.begin(), idx_a_.end(), [&](std::uint32_t x, std::uint32_t y) { return orders_[x].seq < orders_[y].seq; });
        for (std::uint32_t i : idx_a_) f(static_cast<const AuctionOrder&>(orders_[i]));
    }

    // Drop everything (after carry-forward). Keeps reserved capacity.
    void clear() noexcept {
        for (const AuctionOrder& o : orders_)
            if (o.live) index_.erase(o.id);
        orders_.clear();
    }

    [[nodiscard]] std::uint64_t open_qty(Side side) const noexcept {
        std::uint64_t q = 0;
        for (const AuctionOrder& o : orders_)
            if (o.live && o.side == side) q += o.open();
        return q;
    }

    [[nodiscard]] std::size_t live_count() const noexcept {
        std::size_t n = 0;
        for (const AuctionOrder& o : orders_) n += (o.live && o.open() > 0);
        return n;
    }

    // ------------------------------------------------------------- snapshots
    // The whole slot vector is captured, cancelled slots included: they still count
    // against the capacity, so dropping them would change when PoolExhausted fires.
    [[nodiscard]] std::size_t slots() const noexcept { return orders_.size(); }
    [[nodiscard]] std::uint64_t sequence() const noexcept { return seq_; }
    template <class F>
    void for_each_slot(F&& f) const {
        for (const AuctionOrder& o : orders_) f(o);
    }
    // Append one captured slot verbatim (seq, fill and live flag included).
    bool restore_slot(const AuctionOrder& o) {
        if (orders_.size() >= capacity_ || o.filled > o.qty) return false;
        const auto slot = static_cast<std::uint32_t>(orders_.size());
        if (o.live && !index_.insert(o.id, AuctionRef{instrument_, slot})) return false;
        orders_.push_back(o);
        return true;
    }
    void restore_sequence(std::uint64_t seq) noexcept { seq_ = seq; }

private:
    std::uint32_t instrument_;
    std::size_t capacity_;
    AuctionIndex& index_;
    std::vector<AuctionOrder> orders_;
    std::uint64_t seq_ = 0;
    mutable std::vector<PQ> buys_, sells_;
    mutable std::vector<Price> cands_;
    std::vector<std::uint32_t> idx_a_, idx_b_;
};

}  // namespace meridian::nse
