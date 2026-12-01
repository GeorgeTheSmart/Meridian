#pragma once
// NSE Stop-Loss book.
//
// "Stop Loss orders are stored in this book till the trigger price specified in the
//  order is reached or surpassed. When the trigger price is reached or surpassed, the
//  order is released in the Regular lot book."                        -- NSE NEAT+ docs
//   * Buy  stop fires when LTP >= trigger  -> the lowest buy trigger fires first.
//   * Sell stop fires when LTP <= trigger  -> the highest sell trigger fires first.
//   * Same trigger price: FIFO.
//
// Same building blocks as the regular book: a flat ladder over the price band
// (indexed by trigger tick), intrusive FIFO lists, a two-level bitmap to find the
// next trigger, and a pooled node store shared by every instrument on the core.
// Zero allocations after construction.

#include <cstddef>
#include <cstdint>
#include <vector>

#include "meridian/flat_hash_map.hpp"
#include "meridian/level_bitmap.hpp"
#include "meridian/memory_pool.hpp"
#include "meridian/types.hpp"

namespace meridian::nse {

struct alignas(kCacheLine) StopOrder {
    StopOrder* prev = nullptr;
    StopOrder* next = nullptr;
    OrderId  id = 0;
    Price    trigger = 0;   // ticks
    Price    limit = 0;     // ticks (unused for SL-M)
    Qty      qty = 0;
    Qty      disclosed = 0;
    TraderId client = 0;
    std::uint32_t instrument = 0;
    Side     side = Side::Buy;
    bool     market = false;  // SL-M
    Validity validity = Validity::Day;
    StpMode  stp = StpMode::CancelPassive;
};
static_assert(sizeof(StopOrder) == kCacheLine);

struct StopStore {
    explicit StopStore(std::size_t capacity) : pool(capacity), index(capacity) {}
    ObjectPool<StopOrder> pool;
    FlatHashMap<StopOrder*> index;
};

class StopLadder {
    struct Level {
        StopOrder* head = nullptr;
        StopOrder* tail = nullptr;
    };

public:
    StopLadder(Price min_tick, Price max_tick, StopStore& store, std::uint32_t instrument)
        : min_(min_tick),
          n_(static_cast<std::size_t>(max_tick - min_tick + 1)),
          buy_(n_), sell_(n_), buy_map_(n_), sell_map_(n_),
          store_(store), instrument_(instrument) {}

    // Returns false if the shared stop pool is exhausted.
    bool add(const StopOrder& o) {
        StopOrder* s = store_.pool.allocate(o);
        if (s == nullptr) [[unlikely]] return false;
        s->prev = s->next = nullptr;
        s->instrument = instrument_;
        const std::size_t i = idx(s->trigger);
        Level& lv = (s->side == Side::Buy ? buy_ : sell_)[i];
        s->prev = lv.tail;
        if (lv.tail) lv.tail->next = s; else lv.head = s;
        lv.tail = s;
        (s->side == Side::Buy ? buy_map_ : sell_map_).set(i);
        store_.index.insert(s->id, s);
        ++count_;
        return true;
    }

    [[nodiscard]] StopOrder* find(OrderId id) noexcept {
        StopOrder** p = store_.index.find(id);
        return (p && (*p)->instrument == instrument_) ? *p : nullptr;
    }

    // Unlink + free. Copy anything you need first.
    void remove(StopOrder* s) noexcept {
        const std::size_t i = idx(s->trigger);
        Level& lv = (s->side == Side::Buy ? buy_ : sell_)[i];
        if (s->prev) s->prev->next = s->next; else lv.head = s->next;
        if (s->next) s->next->prev = s->prev; else lv.tail = s->prev;
        if (lv.head == nullptr) (s->side == Side::Buy ? buy_map_ : sell_map_).clear(i);
        store_.index.erase(s->id);
        store_.pool.deallocate(s);
        --count_;
    }

    // Oldest stop on `side` whose trigger condition holds at `ltp` (ticks), or nullptr.
    [[nodiscard]] StopOrder* next_triggered(Side side, Price ltp) noexcept {
        if (side == Side::Buy) {
            const std::size_t i = buy_map_.next(0);  // lowest buy trigger
            if (i == LevelBitmap::npos || min_ + static_cast<Price>(i) > ltp) return nullptr;
            return buy_[i].head;
        }
        const std::size_t i = sell_map_.prev(n_ - 1);  // highest sell trigger
        if (i == LevelBitmap::npos || min_ + static_cast<Price>(i) < ltp) return nullptr;
        return sell_[i].head;
    }

    // Any stop at all (used for end-of-day expiry): buys first, then sells.
    [[nodiscard]] StopOrder* any() noexcept {
        std::size_t i = buy_map_.next(0);
        if (i != LevelBitmap::npos) return buy_[i].head;
        i = sell_map_.next(0);
        return i != LevelBitmap::npos ? sell_[i].head : nullptr;
    }

    [[nodiscard]] std::size_t size() const noexcept { return count_; }
    [[nodiscard]] bool in_range(Price t) const noexcept { return t >= min_ && t < min_ + static_cast<Price>(n_); }

    // Every pending stop: buys then sells, by trigger, FIFO within a trigger. add()-ing
    // them back in this order rebuilds the ladder exactly (snapshots).
    template <class F>
    void for_each(F&& f) const {
        for (std::size_t i = buy_map_.next(0); i != LevelBitmap::npos; i = buy_map_.next(i + 1))
            for (const StopOrder* s = buy_[i].head; s; s = s->next) f(*s);
        for (std::size_t i = sell_map_.next(0); i != LevelBitmap::npos; i = sell_map_.next(i + 1))
            for (const StopOrder* s = sell_[i].head; s; s = s->next) f(*s);
    }

private:
    [[nodiscard]] std::size_t idx(Price t) const noexcept { return static_cast<std::size_t>(t - min_); }

    Price min_;
    std::size_t n_;
    std::vector<Level> buy_, sell_;
    LevelBitmap buy_map_, sell_map_;
    StopStore& store_;
    std::uint32_t instrument_;
    std::size_t count_ = 0;
};

}  // namespace meridian::nse
