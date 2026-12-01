#pragma once
// Meridian price-time priority limit order book (single instrument).
//
// Layout
//   bid_levels_/ask_levels_ : flat arrays of PriceLevel, index = price - min_price (prices in ticks).
//                             O(1) level lookup, no tree rebalancing, no pointer chase.
//   PriceLevel              : intrusive doubly-linked FIFO of Order nodes
//                             (prev/next live inside the Order -> no list-node allocs,
//                             O(1) unlink from the middle on cancel).
//   bid_map_/ask_map_       : two-level bitmaps of non-empty levels, so the next best
//                             price after a level empties is found with ctz/clz.
//   store_                  : pre-allocated Order pool + OrderId -> Order* index. It can be
//                             owned by the book or *shared* by every book on a matching core
//                             (one pool for 2,000 symbols instead of 2,000 pools).
//
// Semantics
//   * Price-time priority: better price first, then FIFO within a price.
//   * Trades execute at the resting (maker) order's price.
//   * Remainder policy per order: Rest (DAY limit), Cancel (IOC / core market), or
//     Passivate (NSE market-order rule, see OrderSpec).
//   * Disclosed quantity ("iceberg"): only `disclosed` is visible; when it fills, the next
//     slice is revealed *keeping the original time priority*. Hidden qty is not in depth.
//   * Self-trade prevention: if the aggressor would match a resting order with the same
//     non-zero client id, the active order's StpMode decides which side is cancelled.
//   * Modify: reducing total qty at the same price keeps time priority (hidden qty is
//     reduced first); any price change or qty increase is a cancel/replace.
//
// Thread-safety: none, intentionally. Exactly one thread (the matching thread) owns a book.

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

#include "meridian/events.hpp"
#include "meridian/flat_hash_map.hpp"
#include "meridian/level_bitmap.hpp"
#include "meridian/memory_pool.hpp"
#include "meridian/types.hpp"

namespace meridian {

// One order == one cache line: a node never straddles two lines, and updating
// a maker during a fill touches exactly one line.
struct alignas(kCacheLine) Order {
    Order*   prev      = nullptr;
    Order*   next      = nullptr;
    OrderId  id        = 0;
    Price    price     = 0;   // ticks
    Qty      qty       = 0;   // visible (displayed) open quantity
    Qty      hidden    = 0;   // undisclosed reserve (disclosed-quantity orders)
    Qty      disclosed = 0;   // slice size; 0 = fully displayed order
    TraderId trader    = 0;   // client id used for self-trade prevention (0 = none)
    std::uint32_t book_id = 0;
    Side     side      = Side::Buy;
    StpMode  stp       = StpMode::CancelPassive;

    [[nodiscard]] Qty open_qty() const noexcept { return qty + hidden; }
};
static_assert(sizeof(Order) == kCacheLine);

struct PriceLevel {
    Order*        head      = nullptr;  // oldest order (first to fill)
    Order*        tail      = nullptr;  // newest order
    std::uint64_t total_qty = 0;        // visible quantity only (what market depth shows)
    std::uint32_t count     = 0;

    [[nodiscard]] bool empty() const noexcept { return head == nullptr; }

    void push_back(Order* o) noexcept {
        o->prev = tail;
        o->next = nullptr;
        if (tail) tail->next = o; else head = o;
        tail = o;
        total_qty += o->qty;
        ++count;
    }

    void erase(Order* o) noexcept {
        if (o->prev) o->prev->next = o->next; else head = o->next;
        if (o->next) o->next->prev = o->prev; else tail = o->prev;
        total_qty -= o->qty;
        --count;
        o->prev = o->next = nullptr;
    }
};

struct BookConfig {
    Price min_price = 1;                 // inclusive, ticks
    Price max_price = 200'000;           // inclusive, ticks
    std::size_t max_orders = 1'000'000;  // capacity of an *owned* store (ignored with a shared store)
    std::uint32_t book_id = 0;           // distinguishes books sharing one store
};

// Pool + id index. One per book, or one per matching core shared by many books.
template <class IdHash = SequentialIdHash>
struct OrderStore {
    explicit OrderStore(std::size_t capacity) : pool(capacity), index(capacity) {}
    ObjectPool<Order> pool;
    FlatHashMap<Order*, IdHash> index;
};

// What happens to quantity left after matching.
enum class Remainder : std::uint8_t {
    Rest,       // DAY limit: rest at `limit`
    Cancel,     // IOC (and core-book market orders): cancel
    Passivate,  // NSE market order (CMTR54851): if counter orders remain (i.e. beyond the
                // protection band) cancel; else rest at the best same-side price; else rest
                // at `fallback_price` (LTP).
};

// Full order description used by submit()/inject().
struct OrderSpec {
    OrderId   id = 0;
    Side      side = Side::Buy;
    bool      has_limit = true;   // false = match at any price
    Price     limit = 0;          // ticks; for market orders this is the protection bound
    Qty       qty = 0;
    Qty       disclosed = 0;      // 0 = fully displayed
    TraderId  client = 0;         // 0 = no self-trade prevention
    StpMode   stp = StpMode::CancelPassive;
    Remainder remainder = Remainder::Rest;
    Price     fallback_price = 0; // Passivate only
    Price     report_price = 0;   // price echoed on Accepted/Cancelled events
};

// IdHash: SequentialIdHash for exchange-assigned monotonic IDs (default, fastest),
// FibonacciHash when order IDs are client-chosen / untrusted (see flat_hash_map.hpp).
template <BookListener Listener, class IdHash = SequentialIdHash>
class OrderBook {
public:
    static constexpr std::size_t npos = LevelBitmap::npos;
    using Store = OrderStore<IdHash>;

    // Book with its own store.
    OrderBook(const BookConfig& cfg, Listener& listener)
        : OrderBook(cfg, listener, nullptr) {}

    // Book using a store shared with other books on the same matching thread.
    OrderBook(const BookConfig& cfg, Listener& listener, Store& shared)
        : OrderBook(cfg, listener, &shared) {}

    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;

    // ---------------------------------------------------------------- commands

    // Classic interface: Limit (rest), Market (any price, cancel rest), IOC (limit, cancel rest).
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
            default:
                return reject(id, side, price, qty, RejectReason::UnsupportedOrderType);
        }
        s.report_price = s.has_limit ? price : 0;
        submit(s);
    }

    // Validate, emit Accepted, match, apply the remainder policy.
    void submit(const OrderSpec& s) { process(s, /*announce=*/true); }

    // Same as submit() but without Accepted (order was already acknowledged elsewhere,
    // e.g. a triggered stop-loss or an order carried over from the pre-open auction).
    void inject(const OrderSpec& s) { process(s, /*announce=*/false); }

    void cancel(OrderId id, RejectReason why = RejectReason::None) {
        Order* o = lookup(id);
        if (o == nullptr) [[unlikely]] return reject(id, Side::Buy, 0, 0, RejectReason::UnknownOrder);
        const ExecReport ev{EventType::Cancelled, o->side, why, id, 0, o->price, o->open_qty(), 0, 0, 0};
        unlink_and_free(o);
        emit(ev);
    }

    void modify(OrderId id, Price new_price, Qty new_qty) {
        Order* o = lookup(id);
        if (o == nullptr) [[unlikely]] return reject(id, Side::Buy, new_price, new_qty, RejectReason::UnknownOrder);
        if (!in_range(new_price)) [[unlikely]]
            return reject(id, o->side, new_price, new_qty, RejectReason::InvalidPrice);
        if (new_qty == 0) return cancel(id);

        const Qty open = o->open_qty();
        if (new_price == o->price && new_qty <= open) {
            // Pure size reduction: keep queue position. Hidden reserve is reduced first.
            Qty cut = open - new_qty;
            const Qty from_hidden = std::min(cut, o->hidden);
            o->hidden -= from_hidden;
            cut -= from_hidden;
            o->qty -= cut;
            level_of(o).total_qty -= cut;
            emit({EventType::Modified, o->side, RejectReason::None, id, 0, new_price, new_qty, new_qty, 0, 0});
            return;
        }

        // Cancel/replace: loses time priority, and the new price may cross.
        OrderSpec s;
        s.id = id;
        s.side = o->side;
        s.limit = new_price;
        s.qty = new_qty;
        s.disclosed = o->disclosed < new_qty ? o->disclosed : 0;
        s.client = o->trader;
        s.stp = o->stp;
        s.remainder = Remainder::Rest;
        s.report_price = new_price;
        unlink_and_free(o);
        emit({EventType::Modified, s.side, RejectReason::None, id, 0, new_price, new_qty, new_qty, 0, 0});
        execute(s);
    }

    // Cancel every resting order (e.g. DAY orders at market close). Bids first, best to worst.
    void cancel_all(RejectReason why) {
        for (Side side : {Side::Buy, Side::Sell}) {
            for (;;) {
                const std::size_t i = side == Side::Buy ? best_bid_ : best_ask_;
                if (i == npos) break;
                cancel(levels(side)[i].head->id, why);
            }
        }
    }

    // ------------------------------------------------------------------ queries

    [[nodiscard]] std::optional<Price> best_bid() const noexcept {
        return best_bid_ == npos ? std::nullopt : std::optional<Price>(to_price(best_bid_));
    }
    [[nodiscard]] std::optional<Price> best_ask() const noexcept {
        return best_ask_ == npos ? std::nullopt : std::optional<Price>(to_price(best_ask_));
    }
    [[nodiscard]] bool side_empty(Side s) const noexcept { return (s == Side::Buy ? best_bid_ : best_ask_) == npos; }

    // Visible quantity at a price (what market depth shows).
    [[nodiscard]] std::uint64_t volume_at(Side side, Price price) const noexcept {
        if (!in_range(price)) return 0;
        return levels(side)[to_index(price)].total_qty;
    }

    [[nodiscard]] std::uint32_t orders_at(Side side, Price price) const noexcept {
        if (!in_range(price)) return 0;
        return levels(side)[to_index(price)].count;
    }

    [[nodiscard]] const Order* find(OrderId id) const noexcept { return const_cast<OrderBook*>(this)->lookup(id); }
    [[nodiscard]] bool contains(OrderId id) const noexcept { return find(id) != nullptr; }

    [[nodiscard]] std::size_t order_count() const noexcept { return resting_; }
    [[nodiscard]] std::size_t pool_available() const noexcept { return store_->pool.available(); }
    [[nodiscard]] const BookConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] bool in_range(Price p) const noexcept { return p >= cfg_.min_price && p <= cfg_.max_price; }

    // Visit up to `max_levels` non-empty levels from the touch outward:
    // f(Price price, uint64_t visible_qty, uint32_t order_count).
    template <class F>
    void for_each_level(Side side, std::size_t max_levels, F&& f) const {
        const LevelBitmap& map = side == Side::Buy ? bid_map_ : ask_map_;
        std::size_t i = side == Side::Buy ? best_bid_ : best_ask_;
        for (std::size_t n = 0; i != npos && n < max_levels; ++n) {
            const PriceLevel& lvl = levels(side)[i];
            f(to_price(i), lvl.total_qty, lvl.count);
            if (side == Side::Buy) i = (i == 0) ? npos : map.prev(i - 1);
            else i = map.next(i + 1);
        }
    }

    // Visit resting orders at one price in time priority: f(const Order&).
    template <class F>
    void for_each_order_at(Side side, Price price, F&& f) const {
        if (!in_range(price)) return;
        for (const Order* o = levels(side)[to_index(price)].head; o; o = o->next) f(*o);
    }

    // ------------------------------------------------------------- snapshots

    // Visit every resting order: bids best to worst, then asks best to worst, each
    // level in time priority. restore()-ing them in this order rebuilds every queue.
    template <class F>
    void for_each_resting(F&& f) const {
        for (std::size_t i = best_bid_; i != npos; i = (i == 0) ? npos : bid_map_.prev(i - 1))
            for (const Order* o = bid_levels_[i].head; o; o = o->next) f(*o);
        for (std::size_t i = best_ask_; i != npos; i = ask_map_.next(i + 1))
            for (const Order* o = ask_levels_[i].head; o; o = o->next) f(*o);
    }

    // Everything that defines a resting order (Order minus its list links).
    struct RestingOrder {
        OrderId  id = 0;
        Price    price = 0;
        Qty      qty = 0;        // visible
        Qty      hidden = 0;
        Qty      disclosed = 0;
        TraderId trader = 0;
        Side     side = Side::Buy;
        StpMode  stp = StpMode::CancelPassive;
    };

    // Put an order back exactly as captured: no matching, no events. It joins the
    // tail of its level, so restoring in for_each_resting() order reproduces time
    // priority. Returns false (and changes nothing) on input no live book could hold.
    bool restore(const RestingOrder& r) {
        if (r.id == 0 || r.qty == 0 || !in_range(r.price) || store_->index.contains(r.id)) return false;
        if (r.hidden > 0 && r.disclosed == 0) return false;
        Order* o = store_->pool.allocate();
        if (o == nullptr) return false;
        o->id = r.id;
        o->price = r.price;
        o->qty = r.qty;
        o->hidden = r.hidden;
        o->disclosed = r.disclosed;
        o->trader = r.trader;
        o->side = r.side;
        o->stp = r.stp;
        place(o);
        return true;
    }

private:
    OrderBook(const BookConfig& cfg, Listener& listener, Store* shared)
        : cfg_(validate(cfg, shared != nullptr)),
          listener_(listener),
          num_levels_(static_cast<std::size_t>(cfg.max_price - cfg.min_price + 1)),
          bid_levels_(num_levels_),
          ask_levels_(num_levels_),
          bid_map_(num_levels_),
          ask_map_(num_levels_),
          owned_(shared ? nullptr : std::make_unique<Store>(cfg.max_orders)),
          store_(shared ? shared : owned_.get()) {}

    static const BookConfig& validate(const BookConfig& c, bool shared_store) {
        if (c.max_price < c.min_price) throw std::invalid_argument("BookConfig: max_price < min_price");
        if (!shared_store && c.max_orders == 0) throw std::invalid_argument("BookConfig: max_orders == 0");
        return c;
    }

    [[nodiscard]] std::size_t to_index(Price p) const noexcept { return static_cast<std::size_t>(p - cfg_.min_price); }
    [[nodiscard]] Price to_price(std::size_t i) const noexcept { return cfg_.min_price + static_cast<Price>(i); }

    [[nodiscard]] const std::vector<PriceLevel>& levels(Side s) const noexcept {
        return s == Side::Buy ? bid_levels_ : ask_levels_;
    }
    [[nodiscard]] PriceLevel& level_of(const Order* o) noexcept {
        return (o->side == Side::Buy ? bid_levels_ : ask_levels_)[to_index(o->price)];
    }

    // Index lookup restricted to this book (the store may be shared).
    [[nodiscard]] Order* lookup(OrderId id) noexcept {
        Order** slot = store_->index.find(id);
        if (slot == nullptr) return nullptr;
        Order* o = *slot;
        return o->book_id == cfg_.book_id ? o : nullptr;
    }

    void emit(const ExecReport& r) { listener_.on_event(r); }

    void reject(OrderId id, Side side, Price price, Qty qty, RejectReason why) {
        emit({EventType::Rejected, side, why, id, 0, price, qty, 0, 0, 0});
    }

    void process(const OrderSpec& s, bool announce) {
        if (s.id == 0) [[unlikely]] return reject(s.id, s.side, s.report_price, s.qty, RejectReason::InvalidId);
        if (s.qty == 0) [[unlikely]] return reject(s.id, s.side, s.report_price, s.qty, RejectReason::InvalidQty);
        if (s.has_limit && !in_range(s.limit)) [[unlikely]]
            return reject(s.id, s.side, s.report_price, s.qty, RejectReason::InvalidPrice);
        if (store_->index.contains(s.id)) [[unlikely]]
            return reject(s.id, s.side, s.report_price, s.qty, RejectReason::DuplicateId);

        if (announce) emit({EventType::Accepted, s.side, RejectReason::None, s.id, 0, s.report_price, s.qty, s.qty, 0, 0});
        execute(s);
    }

    struct MatchResult {
        Qty remaining;
        bool stp_cancelled_active;
    };

    void execute(const OrderSpec& s) {
        const MatchResult m = s.side == Side::Buy ? match<Side::Buy>(s) : match<Side::Sell>(s);
        if (m.stp_cancelled_active) [[unlikely]] {
            emit({EventType::Cancelled, s.side, RejectReason::SelfTrade, s.id, 0, s.report_price, m.remaining, 0, 0, 0});
            return;
        }
        if (m.remaining == 0) return;

        switch (s.remainder) {
            case Remainder::Rest:
                rest(s, s.limit, m.remaining);
                return;
            case Remainder::Cancel:
                emit({EventType::Cancelled, s.side, RejectReason::None, s.id, 0, s.report_price, m.remaining, 0, 0, 0});
                return;
            case Remainder::Passivate: {
                if (!side_empty(opposite(s.side))) {
                    // Counter orders exist beyond the protection band.
                    emit({EventType::Cancelled, s.side, RejectReason::PriceProtection, s.id, 0, s.report_price,
                          m.remaining, 0, 0, 0});
                    return;
                }
                const auto same_best = s.side == Side::Buy ? best_bid() : best_ask();
                const Price px = same_best ? *same_best : s.fallback_price;
                if (!in_range(px)) [[unlikely]] {
                    emit({EventType::Cancelled, s.side, RejectReason::PriceProtection, s.id, 0, s.report_price,
                          m.remaining, 0, 0, 0});
                    return;
                }
                emit({EventType::Modified, s.side, RejectReason::MarketToLimit, s.id, 0, px, m.remaining, m.remaining, 0, 0});
                rest(s, px, m.remaining);
                return;
            }
        }
    }

    // Hot loop. Templated on the aggressor side so the price comparison and the
    // choice of book side are resolved at compile time.
    template <Side S>
    MatchResult match(const OrderSpec& s) {
        constexpr bool kBuy = (S == Side::Buy);
        std::vector<PriceLevel>& book = kBuy ? ask_levels_ : bid_levels_;
        LevelBitmap& map = kBuy ? ask_map_ : bid_map_;
        std::size_t& best = kBuy ? best_ask_ : best_bid_;
        Qty qty = s.qty;

        while (qty > 0 && best != npos) {
            const Price level_px = to_price(best);
            if (s.has_limit) {
                if constexpr (kBuy) { if (level_px > s.limit) break; }
                else                { if (level_px < s.limit) break; }
            }

            PriceLevel& lvl = book[best];
            while (qty > 0 && !lvl.empty()) {
                Order* maker = lvl.head;

                if (s.client != 0 && maker->trader == s.client) [[unlikely]] {
                    if (s.stp == StpMode::CancelActive) return {qty, true};
                    // Cancel the passive order and keep matching.
                    const ExecReport ev{EventType::Cancelled, maker->side, RejectReason::SelfTrade, maker->id, 0,
                                        level_px, maker->open_qty(), 0, 0, 0};
                    remove_maker(lvl, maker);
                    emit(ev);
                    continue;
                }

                const Qty fill = std::min(qty, maker->qty);
                maker->qty -= fill;
                lvl.total_qty -= fill;
                qty -= fill;
                emit({EventType::Trade, S, RejectReason::None, s.id, maker->id, level_px, fill, qty,
                      maker->open_qty(), 0});
                if (maker->qty == 0) {
                    if (maker->hidden > 0) {
                        // Reveal the next slice; it keeps the original time priority (stays at head).
                        const Qty slice = std::min(maker->disclosed, maker->hidden);
                        maker->hidden -= slice;
                        maker->qty = slice;
                        lvl.total_qty += slice;
                    } else {
                        remove_maker(lvl, maker);
                    }
                }
            }

            if (lvl.empty()) {
                map.clear(best);
                best = kBuy ? map.next(best) : map.prev(best);
            }
        }
        return {qty, false};
    }

    void remove_maker(PriceLevel& lvl, Order* maker) noexcept {
        lvl.erase(maker);
        store_->index.erase(maker->id);
        store_->pool.deallocate(maker);
        --resting_;
    }

    void rest(const OrderSpec& s, Price price, Qty open) {
        Order* o = store_->pool.allocate();
        if (o == nullptr) [[unlikely]] {
            emit({EventType::Cancelled, s.side, RejectReason::PoolExhausted, s.id, 0, s.report_price, open, 0, 0, 0});
            return;
        }
        const bool iceberg = s.disclosed > 0 && s.disclosed < open;
        o->id = s.id;
        o->price = price;
        o->qty = iceberg ? s.disclosed : open;
        o->hidden = open - o->qty;
        o->disclosed = iceberg ? s.disclosed : 0;
        o->trader = s.client;
        o->side = s.side;
        o->stp = s.stp;
        place(o);
    }

    // Link a filled-in node at the tail of its level and index it.
    void place(Order* o) noexcept {
        o->book_id = cfg_.book_id;
        const std::size_t idx = to_index(o->price);
        if (o->side == Side::Buy) {
            bid_levels_[idx].push_back(o);
            bid_map_.set(idx);
            if (best_bid_ == npos || idx > best_bid_) best_bid_ = idx;
        } else {
            ask_levels_[idx].push_back(o);
            ask_map_.set(idx);
            if (best_ask_ == npos || idx < best_ask_) best_ask_ = idx;
        }
        [[maybe_unused]] const bool ok = store_->index.insert(o->id, o);
        assert(ok && "index capacity >= pool capacity, so insert cannot fail");
        ++resting_;
    }

    void unlink_and_free(Order* o) {
        const std::size_t idx = to_index(o->price);
        if (o->side == Side::Buy) {
            PriceLevel& lvl = bid_levels_[idx];
            lvl.erase(o);
            if (lvl.empty()) {
                bid_map_.clear(idx);
                if (idx == best_bid_) best_bid_ = bid_map_.prev(idx);
            }
        } else {
            PriceLevel& lvl = ask_levels_[idx];
            lvl.erase(o);
            if (lvl.empty()) {
                ask_map_.clear(idx);
                if (idx == best_ask_) best_ask_ = ask_map_.next(idx);
            }
        }
        store_->index.erase(o->id);
        store_->pool.deallocate(o);
        --resting_;
    }

    BookConfig cfg_;
    Listener& listener_;
    std::size_t num_levels_;
    std::vector<PriceLevel> bid_levels_;
    std::vector<PriceLevel> ask_levels_;
    LevelBitmap bid_map_;
    LevelBitmap ask_map_;
    std::size_t best_bid_ = npos;
    std::size_t best_ask_ = npos;
    std::unique_ptr<Store> owned_;
    Store* store_;
    std::size_t resting_ = 0;
};

}  // namespace meridian
