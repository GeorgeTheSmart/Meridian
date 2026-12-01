#pragma once
// Deliberately simple "textbook" order book built from std::map + std::list +
// std::unordered_map. It has exactly the same semantics and event stream as
// meridian::OrderBook (including self-trade prevention, disclosed quantity and the
// remainder policies), and serves two purposes:
//
//   1. Test oracle: the differential fuzz test drives both books with the same
//      random command stream and requires identical execution reports.
//   2. Benchmark baseline: shows what the custom data structures buy you.

#include <algorithm>
#include <functional>
#include <list>
#include <map>
#include <optional>
#include <unordered_map>

#include "meridian/events.hpp"
#include "meridian/order_book.hpp"
#include "meridian/types.hpp"

namespace meridian::support {

template <BookListener Listener>
class ReferenceBook {
    struct RO {
        OrderId id;
        Qty qty;
        Qty hidden;
        Qty disclosed;
        TraderId trader;
        StpMode stp;
    };
    using Queue = std::list<RO>;
    struct Loc {
        Side side;
        Price price;
        typename Queue::iterator it;
    };

public:
    ReferenceBook(const BookConfig& cfg, Listener& l) : cfg_(cfg), l_(l) {}

    void add(OrderId id, Side side, OrderType type, Price price, Qty qty, TraderId trader = 0) {
        OrderSpec s;
        s.id = id;
        s.side = side;
        s.qty = qty;
        s.client = trader;
        switch (type) {
            case OrderType::Limit:  s.limit = price; s.remainder = Remainder::Rest; break;
            case OrderType::IOC:    s.limit = price; s.remainder = Remainder::Cancel; break;
            case OrderType::Market: s.has_limit = false; s.remainder = Remainder::Cancel; break;
            default: return reject(id, side, price, qty, RejectReason::UnsupportedOrderType);
        }
        s.report_price = s.has_limit ? price : 0;
        submit(s);
    }

    void submit(const OrderSpec& s) { process(s, true); }
    void inject(const OrderSpec& s) { process(s, false); }

    void cancel(OrderId id, RejectReason why = RejectReason::None) {
        auto w = where_.find(id);
        if (w == where_.end()) return reject(id, Side::Buy, 0, 0, RejectReason::UnknownOrder);
        const Loc loc = w->second;
        const Qty q = loc.it->qty + loc.it->hidden;
        erase(loc);
        where_.erase(w);
        l_.on_event({EventType::Cancelled, loc.side, why, id, 0, loc.price, q, 0, 0, 0});
    }

    void modify(OrderId id, Price new_price, Qty new_qty) {
        auto w = where_.find(id);
        if (w == where_.end()) return reject(id, Side::Buy, new_price, new_qty, RejectReason::UnknownOrder);
        Loc loc = w->second;
        if (!in_range(new_price)) return reject(id, loc.side, new_price, new_qty, RejectReason::InvalidPrice);
        if (new_qty == 0) return cancel(id);
        RO& o = *loc.it;
        const Qty open = o.qty + o.hidden;
        if (new_price == loc.price && new_qty <= open) {
            Qty cut = open - new_qty;
            const Qty h = std::min(cut, o.hidden);
            o.hidden -= h;
            cut -= h;
            o.qty -= cut;
            l_.on_event({EventType::Modified, loc.side, RejectReason::None, id, 0, new_price, new_qty, new_qty, 0, 0});
            return;
        }
        OrderSpec s;
        s.id = id;
        s.side = loc.side;
        s.limit = new_price;
        s.qty = new_qty;
        s.disclosed = o.disclosed < new_qty ? o.disclosed : 0;
        s.client = o.trader;
        s.stp = o.stp;
        s.remainder = Remainder::Rest;
        s.report_price = new_price;
        erase(loc);
        where_.erase(w);
        l_.on_event({EventType::Modified, s.side, RejectReason::None, id, 0, new_price, new_qty, new_qty, 0, 0});
        execute(s);
    }

    void cancel_all(RejectReason why) {
        while (!bids_.empty()) cancel(bids_.begin()->second.front().id, why);
        while (!asks_.empty()) cancel(asks_.begin()->second.front().id, why);
    }

    std::optional<Price> best_bid() const { return bids_.empty() ? std::nullopt : std::optional(bids_.begin()->first); }
    std::optional<Price> best_ask() const { return asks_.empty() ? std::nullopt : std::optional(asks_.begin()->first); }
    std::size_t order_count() const { return where_.size(); }

    std::uint64_t volume_at(Side s, Price p) const {
        std::uint64_t v = 0;
        auto sum = [&](const auto& m) {
            if (auto it = m.find(p); it != m.end())
                for (const auto& o : it->second) v += o.qty;
        };
        if (s == Side::Buy) sum(bids_); else sum(asks_);
        return v;
    }

private:
    bool in_range(Price p) const { return p >= cfg_.min_price && p <= cfg_.max_price; }

    void reject(OrderId id, Side s, Price p, Qty q, RejectReason r) {
        l_.on_event({EventType::Rejected, s, r, id, 0, p, q, 0, 0, 0});
    }

    void process(const OrderSpec& s, bool announce) {
        if (s.id == 0) return reject(s.id, s.side, s.report_price, s.qty, RejectReason::InvalidId);
        if (s.qty == 0) return reject(s.id, s.side, s.report_price, s.qty, RejectReason::InvalidQty);
        if (s.has_limit && !in_range(s.limit)) return reject(s.id, s.side, s.report_price, s.qty, RejectReason::InvalidPrice);
        if (where_.count(s.id)) return reject(s.id, s.side, s.report_price, s.qty, RejectReason::DuplicateId);
        if (announce)
            l_.on_event({EventType::Accepted, s.side, RejectReason::None, s.id, 0, s.report_price, s.qty, s.qty, 0, 0});
        execute(s);
    }

    void erase(const Loc& loc) {
        auto doit = [&](auto& m) {
            auto lv = m.find(loc.price);
            lv->second.erase(loc.it);
            if (lv->second.empty()) m.erase(lv);
        };
        if (loc.side == Side::Buy) doit(bids_); else doit(asks_);
    }

    struct MR {
        Qty rem;
        bool stp_active;
    };

    template <class M>
    MR match_side(M& m, const OrderSpec& s) {
        Qty qty = s.qty;
        while (qty > 0 && !m.empty()) {
            auto lv = m.begin();
            const Price px = lv->first;
            if (s.has_limit && (s.side == Side::Buy ? px > s.limit : px < s.limit)) break;
            auto& q = lv->second;
            while (qty > 0 && !q.empty()) {
                RO& mk = q.front();
                if (s.client != 0 && mk.trader == s.client) {
                    if (s.stp == StpMode::CancelActive) return {qty, true};
                    const ExecReport ev{EventType::Cancelled, opposite(s.side), RejectReason::SelfTrade, mk.id, 0, px,
                                        mk.qty + mk.hidden, 0, 0, 0};
                    where_.erase(mk.id);
                    q.pop_front();
                    l_.on_event(ev);
                    continue;
                }
                const Qty f = std::min(qty, mk.qty);
                mk.qty -= f;
                qty -= f;
                l_.on_event({EventType::Trade, s.side, RejectReason::None, s.id, mk.id, px, f, qty, mk.qty + mk.hidden, 0});
                if (mk.qty == 0) {
                    if (mk.hidden > 0) {
                        const Qty slice = std::min(mk.disclosed, mk.hidden);
                        mk.hidden -= slice;
                        mk.qty = slice;
                    } else {
                        where_.erase(mk.id);
                        q.pop_front();
                    }
                }
            }
            if (q.empty()) m.erase(lv);
        }
        return {qty, false};
    }

    void execute(const OrderSpec& s) {
        const MR r = s.side == Side::Buy ? match_side(asks_, s) : match_side(bids_, s);
        if (r.stp_active) {
            l_.on_event({EventType::Cancelled, s.side, RejectReason::SelfTrade, s.id, 0, s.report_price, r.rem, 0, 0, 0});
            return;
        }
        if (r.rem == 0) return;
        switch (s.remainder) {
            case Remainder::Rest: rest(s, s.limit, r.rem); return;
            case Remainder::Cancel:
                l_.on_event({EventType::Cancelled, s.side, RejectReason::None, s.id, 0, s.report_price, r.rem, 0, 0, 0});
                return;
            case Remainder::Passivate: {
                const bool counter = s.side == Side::Buy ? !asks_.empty() : !bids_.empty();
                if (counter) {
                    l_.on_event({EventType::Cancelled, s.side, RejectReason::PriceProtection, s.id, 0, s.report_price,
                                 r.rem, 0, 0, 0});
                    return;
                }
                const auto same = s.side == Side::Buy ? best_bid() : best_ask();
                const Price px = same ? *same : s.fallback_price;
                if (!in_range(px)) {
                    l_.on_event({EventType::Cancelled, s.side, RejectReason::PriceProtection, s.id, 0, s.report_price,
                                 r.rem, 0, 0, 0});
                    return;
                }
                l_.on_event({EventType::Modified, s.side, RejectReason::MarketToLimit, s.id, 0, px, r.rem, r.rem, 0, 0});
                rest(s, px, r.rem);
                return;
            }
        }
    }

    void rest(const OrderSpec& s, Price price, Qty open) {
        if (where_.size() >= cfg_.max_orders) {
            l_.on_event({EventType::Cancelled, s.side, RejectReason::PoolExhausted, s.id, 0, s.report_price, open, 0, 0, 0});
            return;
        }
        const bool iceberg = s.disclosed > 0 && s.disclosed < open;
        RO o{s.id, iceberg ? s.disclosed : open, 0, iceberg ? s.disclosed : Qty{0}, s.client, s.stp};
        o.hidden = open - o.qty;
        auto put = [&](auto& m) {
            auto& q = m[price];
            q.push_back(o);
            where_[s.id] = Loc{s.side, price, std::prev(q.end())};
        };
        if (s.side == Side::Buy) put(bids_); else put(asks_);
    }

    BookConfig cfg_;
    Listener& l_;
    std::map<Price, Queue, std::greater<>> bids_;
    std::map<Price, Queue, std::less<>> asks_;
    std::unordered_map<OrderId, Loc> where_;
};

}  // namespace meridian::support
