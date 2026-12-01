#include <algorithm>
#include <atomic>
#include <cstdint>
#include <iostream>
#include <optional>
#include <random>
#include <set>
#include <thread>
#include <unordered_map>
#include <vector>

#include "../support/alloc_counter.hpp"
#include "../support/reference_book.hpp"
#include "meridian/engine.hpp"
#include "meridian/flat_hash_map.hpp"
#include "meridian/level_bitmap.hpp"
#include "meridian/memory_pool.hpp"
#include "meridian/order_book.hpp"
#include "meridian/protocol.hpp"
#include "meridian/spsc_ring.hpp"
#include "test_framework.hpp"

using namespace meridian;

namespace meridian {
std::ostream& operator<<(std::ostream& os, const ExecReport& e) {
    return os << '{' << to_string(e.type) << ' ' << to_string(e.side) << " id=" << e.id << " cid=" << e.counter_id
              << " px=" << e.price << " q=" << e.qty << " lv=" << e.leaves << " clv=" << e.counter_leaves
              << " r=" << to_string(e.reason) << '}';
}
}  // namespace meridian

namespace {

struct Recorder {
    std::vector<ExecReport> ev;
    void on_event(const ExecReport& e) { ev.push_back(e); }
    void clear() { ev.clear(); }
    std::vector<ExecReport> of(EventType t) const {
        std::vector<ExecReport> r;
        for (auto& e : ev) if (e.type == t) r.push_back(e);
        return r;
    }
};

struct Counter {
    std::uint64_t n = 0;
    void on_event(const ExecReport&) noexcept { ++n; }
};

constexpr BookConfig kCfg{1, 10'000, 10'000};

using L = OrderType;
constexpr Side B = Side::Buy;
constexpr Side S = Side::Sell;

}  // namespace

// ============================================================ order book: basics

TEST(empty_book_has_no_touch) {
    Recorder r;
    OrderBook book(kCfg, r);
    CHECK(!book.best_bid());
    CHECK(!book.best_ask());
    CHECK_EQ(book.order_count(), 0u);
}

TEST(limit_orders_rest_and_set_touch) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, B, L::Limit, 100, 10);
    book.add(2, B, L::Limit, 101, 5);
    book.add(3, S, L::Limit, 105, 7);
    book.add(4, S, L::Limit, 103, 3);
    CHECK_EQ(*book.best_bid(), 101);
    CHECK_EQ(*book.best_ask(), 103);
    CHECK_EQ(book.order_count(), 4u);
    CHECK_EQ(book.volume_at(B, 100), 10u);
    CHECK_EQ(r.of(EventType::Accepted).size(), 4u);
    CHECK(r.of(EventType::Trade).empty());
}

TEST(cross_trades_at_maker_price_with_time_priority) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 5);
    book.add(2, S, L::Limit, 100, 5);  // same price, later -> second in queue
    book.add(3, S, L::Limit, 99, 5);   // better price -> first
    r.clear();
    book.add(10, B, L::Limit, 101, 12);
    auto t = r.of(EventType::Trade);
    CHECK_EQ(t.size(), 3u);
    CHECK_EQ(t[0].counter_id, 3u); CHECK_EQ(t[0].price, 99);  CHECK_EQ(t[0].qty, 5u);
    CHECK_EQ(t[1].counter_id, 1u); CHECK_EQ(t[1].price, 100); CHECK_EQ(t[1].qty, 5u);
    CHECK_EQ(t[2].counter_id, 2u); CHECK_EQ(t[2].price, 100); CHECK_EQ(t[2].qty, 2u);
    CHECK_EQ(t[2].leaves, 0u);
    CHECK_EQ(t[2].counter_leaves, 3u);
    CHECK_EQ(book.find(2)->qty, 3u);
    CHECK(!book.find(10));  // fully filled, not resting
    CHECK_EQ(*book.best_ask(), 100);
    CHECK(!book.best_bid());
}

TEST(partial_fill_rests_remainder) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 4);
    book.add(2, B, L::Limit, 100, 10);
    CHECK(!book.best_ask());
    CHECK_EQ(*book.best_bid(), 100);
    CHECK_EQ(book.find(2)->qty, 6u);
    CHECK_EQ(book.volume_at(B, 100), 6u);
}

TEST(sell_aggressor_walks_bids_downward) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, B, L::Limit, 100, 1);
    book.add(2, B, L::Limit, 102, 1);
    book.add(3, B, L::Limit, 101, 1);
    r.clear();
    book.add(9, S, L::Limit, 101, 5);
    auto t = r.of(EventType::Trade);
    CHECK_EQ(t.size(), 2u);
    CHECK_EQ(t[0].price, 102);
    CHECK_EQ(t[1].price, 101);
    CHECK_EQ(*book.best_bid(), 100);
    CHECK_EQ(*book.best_ask(), 101);  // remainder 3 rests at 101
}

TEST(market_order_sweeps_and_cancels_remainder) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 2);
    book.add(2, S, L::Limit, 500, 2);
    r.clear();
    book.add(3, B, L::Market, 0, 10);
    CHECK_EQ(r.of(EventType::Trade).size(), 2u);
    auto c = r.of(EventType::Cancelled);
    CHECK_EQ(c.size(), 1u);
    CHECK_EQ(c[0].qty, 6u);
    CHECK(!book.find(3));
    CHECK(!book.best_ask());
}

TEST(market_order_on_empty_side_is_cancelled) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Market, 0, 10);
    CHECK_EQ(r.ev.size(), 2u);
    CHECK_EQ(r.ev[1].type, EventType::Cancelled);
}

TEST(ioc_respects_limit_and_cancels_remainder) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 2);
    book.add(2, S, L::Limit, 102, 2);
    r.clear();
    book.add(3, B, L::IOC, 101, 10);
    CHECK_EQ(r.of(EventType::Trade).size(), 1u);
    CHECK_EQ(r.of(EventType::Cancelled)[0].qty, 8u);
    CHECK(!book.find(3));
    CHECK_EQ(*book.best_ask(), 102);
}

TEST(cancel_removes_and_updates_touch) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, B, L::Limit, 100, 1);
    book.add(2, B, L::Limit, 90, 1);
    book.add(3, B, L::Limit, 100, 1);
    book.cancel(1);
    CHECK_EQ(*book.best_bid(), 100);
    book.cancel(3);
    CHECK_EQ(*book.best_bid(), 90);
    book.cancel(2);
    CHECK(!book.best_bid());
    CHECK_EQ(book.order_count(), 0u);
    CHECK_EQ(book.pool_available(), kCfg.max_orders);
    r.clear();
    book.cancel(2);
    CHECK_EQ(r.ev[0].reason, RejectReason::UnknownOrder);
}

TEST(cancel_middle_of_queue_preserves_fifo) {
    Recorder r;
    OrderBook book(kCfg, r);
    for (OrderId i = 1; i <= 5; ++i) book.add(i, S, L::Limit, 100, 1);
    book.cancel(3);
    std::vector<OrderId> ids;
    book.for_each_order_at(S, 100, [&](const Order& o) { ids.push_back(o.id); });
    CHECK((ids == std::vector<OrderId>{1, 2, 4, 5}));
    r.clear();
    book.add(9, B, L::Limit, 100, 4);
    auto t = r.of(EventType::Trade);
    CHECK_EQ(t.size(), 4u);
    CHECK_EQ(t[2].counter_id, 4u);
}

TEST(modify_reduce_keeps_priority) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 10);
    book.add(2, S, L::Limit, 100, 10);
    book.modify(1, 100, 4);
    CHECK_EQ(book.volume_at(S, 100), 14u);
    r.clear();
    book.add(3, B, L::Limit, 100, 1);
    CHECK_EQ(r.of(EventType::Trade)[0].counter_id, 1u);
}

TEST(modify_increase_loses_priority) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 10);
    book.add(2, S, L::Limit, 100, 10);
    book.modify(1, 100, 20);
    r.clear();
    book.add(3, B, L::Limit, 100, 1);
    CHECK_EQ(r.of(EventType::Trade)[0].counter_id, 2u);
}

TEST(modify_price_can_cross) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 105, 5);
    book.add(2, B, L::Limit, 100, 5);
    r.clear();
    book.modify(2, 105, 5);
    CHECK_EQ(r.of(EventType::Modified).size(), 1u);
    CHECK_EQ(r.of(EventType::Trade).size(), 1u);
    CHECK_EQ(book.order_count(), 0u);
}

TEST(modify_to_zero_cancels) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 105, 5);
    book.modify(1, 105, 0);
    CHECK_EQ(r.ev.back().type, EventType::Cancelled);
    CHECK_EQ(book.order_count(), 0u);
}

TEST(validation_rejects) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(0, B, L::Limit, 100, 1);
    book.add(1, B, L::Limit, 100, 0);
    book.add(2, B, L::Limit, 0, 1);
    book.add(3, B, L::Limit, 10'001, 1);
    book.add(4, B, L::Limit, 100, 1);
    book.add(4, S, L::Limit, 200, 1);
    book.modify(4, 20'000, 1);
    book.modify(77, 100, 1);
    auto rj = r.of(EventType::Rejected);
    CHECK_EQ(rj.size(), 7u);
    CHECK_EQ(rj[0].reason, RejectReason::InvalidId);
    CHECK_EQ(rj[1].reason, RejectReason::InvalidQty);
    CHECK_EQ(rj[2].reason, RejectReason::InvalidPrice);
    CHECK_EQ(rj[3].reason, RejectReason::InvalidPrice);
    CHECK_EQ(rj[4].reason, RejectReason::DuplicateId);
    CHECK_EQ(rj[5].reason, RejectReason::InvalidPrice);
    CHECK_EQ(rj[6].reason, RejectReason::UnknownOrder);
    CHECK_EQ(book.order_count(), 1u);
}

TEST(pool_exhaustion_cancels_instead_of_allocating) {
    Recorder r;
    OrderBook book(BookConfig{1, 1000, 3}, r);
    book.add(1, B, L::Limit, 10, 1);
    book.add(2, B, L::Limit, 11, 1);
    book.add(3, B, L::Limit, 12, 1);
    book.add(4, B, L::Limit, 13, 1);
    CHECK_EQ(r.ev.back().type, EventType::Cancelled);
    CHECK_EQ(r.ev.back().reason, RejectReason::PoolExhausted);
    CHECK_EQ(book.order_count(), 3u);
    book.cancel(1);
    book.add(4, B, L::Limit, 13, 1);  // slot reused
    CHECK_EQ(book.order_count(), 3u);
    CHECK_EQ(*book.best_bid(), 13);
}

TEST(price_ladder_edges) {
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, B, L::Limit, kCfg.min_price, 1);
    book.add(2, S, L::Limit, kCfg.max_price, 1);
    CHECK_EQ(*book.best_bid(), kCfg.min_price);
    CHECK_EQ(*book.best_ask(), kCfg.max_price);
    book.add(3, B, L::Market, 0, 1);
    CHECK(!book.best_ask());
    book.add(4, S, L::Market, 0, 1);
    CHECK(!book.best_bid());
}

TEST(depth_iteration_from_touch) {
    Recorder r;
    OrderBook book(kCfg, r);
    for (Price p : {100, 98, 95, 99}) book.add(static_cast<OrderId>(p), B, L::Limit, p, 1);
    std::vector<Price> px;
    book.for_each_level(B, 3, [&](Price p, std::uint64_t, std::uint32_t) { px.push_back(p); });
    CHECK((px == std::vector<Price>{100, 99, 98}));
}

// ============================================================ components

TEST(level_bitmap_matches_std_set) {
    std::mt19937_64 rng(7);
    for (std::size_t n : {1u, 63u, 64u, 65u, 4095u, 4096u, 4097u, 300'000u}) {
        LevelBitmap bm(n);
        std::set<std::size_t> ref;
        std::uniform_int_distribution<std::size_t> d(0, n - 1);
        for (int it = 0; it < 4000; ++it) {
            const std::size_t i = d(rng);
            if (rng() & 1) { bm.set(i); ref.insert(i); } else { bm.clear(i); ref.erase(i); }
            const std::size_t q = d(rng);
            auto lo = ref.lower_bound(q);
            CHECK_EQ(bm.next(q), lo == ref.end() ? LevelBitmap::npos : *lo);
            auto up = ref.upper_bound(q);
            CHECK_EQ(bm.prev(q), up == ref.begin() ? LevelBitmap::npos : *std::prev(up));
            CHECK_EQ(bm.test(q), ref.count(q) == 1);
        }
    }
}

template <class Hash>
void flat_hash_map_check() {
    std::mt19937_64 rng(11);
    FlatHashMap<std::uint64_t, Hash> m(5000);
    std::unordered_map<std::uint64_t, std::uint64_t> ref;
    for (int step = 0; step < 300'000; ++step) {
        const std::uint64_t k = 1 + rng() % 8000;  // dense, collision-heavy key space
        const int op = static_cast<int>(rng() % 3);
        if (op == 0) {
            const bool expect = ref.size() < 5000 && !ref.count(k);
            CHECK_EQ(m.insert(k, k * 3), expect);
            if (expect) ref[k] = k * 3;
        } else if (op == 1) {
            CHECK_EQ(m.erase(k), ref.erase(k) == 1);
        } else {
            auto* v = m.find(k);
            auto it = ref.find(k);
            CHECK_EQ(v != nullptr, it != ref.end());
            if (v && it != ref.end()) CHECK_EQ(*v, it->second);
        }
        CHECK_EQ(m.size(), ref.size());
    }
    CHECK(!m.insert(0, 1));
    CHECK(m.find(0) == nullptr);
}

TEST(flat_hash_map_matches_unordered_map) {
    flat_hash_map_check<SequentialIdHash>();
    flat_hash_map_check<FibonacciHash>();
}

TEST(object_pool_reuses_slots) {
    ObjectPool<Order> pool(2);
    Order* a = pool.allocate();
    Order* b = pool.allocate();
    CHECK(a && b && a != b);
    CHECK(pool.allocate() == nullptr);
    pool.deallocate(a);
    CHECK(pool.allocate() == a);  // LIFO free list -> hot, cache-resident slot
    CHECK_EQ(pool.available(), 0u);
}

TEST(protocol_roundtrip_and_malformed) {
    std::vector<std::byte> buf;
    wire::encode_add(buf, 42, 7, 12345, 100, Side::Sell, OrderType::IOC);
    wire::encode_cancel(buf, 42);
    wire::encode_modify(buf, 43, -5, 9);
    CHECK_EQ(buf.size(), wire::kAddLen + wire::kCancelLen + wire::kModifyLen);

    Command c{};
    std::size_t off = 0;
    auto r = wire::decode(buf.data(), buf.size(), c);
    CHECK(r.status == wire::DecodeStatus::Ok);
    CHECK(c.type == Command::Type::Add);
    CHECK_EQ(c.id, 42u); CHECK_EQ(c.trader, 7u); CHECK_EQ(c.price, 12345); CHECK_EQ(c.qty, 100u);
    CHECK(c.side == Side::Sell && c.ord_type == OrderType::IOC);
    off += r.consumed;
    r = wire::decode(buf.data() + off, buf.size() - off, c);
    CHECK(c.type == Command::Type::Cancel && c.id == 42);
    off += r.consumed;
    r = wire::decode(buf.data() + off, buf.size() - off, c);
    CHECK(c.type == Command::Type::Modify && c.id == 43 && c.price == -5 && c.qty == 9);

    CHECK(wire::decode(buf.data(), 5, c).status == wire::DecodeStatus::Incomplete);
    std::vector<std::byte> bad = buf;
    bad[0] = std::byte{'Z'};
    CHECK(wire::decode(bad.data(), bad.size(), c).status == wire::DecodeStatus::Malformed);
    bad = buf;
    bad[1] = std::byte{9};  // wrong length for 'A'
    CHECK(wire::decode(bad.data(), bad.size(), c).status == wire::DecodeStatus::Malformed);
}

TEST(spsc_ring_two_thread_ordering) {
    static SpscRing<std::uint64_t, 1024> ring;  // static: large object, avoid stack
    constexpr std::uint64_t N = 5'000'000;
    std::thread prod([] {
        for (std::uint64_t i = 1; i <= N; ++i)
            while (!ring.try_push(i)) cpu_relax();
    });
    std::uint64_t expect = 1;
    bool ordered = true;
    while (expect <= N) {
        ring.drain([&](std::uint64_t v) { ordered &= (v == expect); ++expect; }, 64);
    }
    prod.join();
    CHECK(ordered);
    CHECK_EQ(expect, N + 1);
}

// ============================================================ guarantees

TEST(hot_path_performs_zero_heap_allocations) {
    Counter c;
    OrderBook book(BookConfig{1, 100'000, 100'000}, c);
    std::mt19937_64 rng(3);
    // Warm everything up, then measure a long mixed run.
    const std::uint64_t before = support::allocation_count();
    OrderId next = 1;
    for (int i = 0; i < 500'000; ++i) {
        const auto r = rng() % 10;
        const Side s = (rng() & 1) ? B : S;
        const Price p = 50'000 + static_cast<Price>(rng() % 40) - 20;
        if (r < 6) book.add(next++, s, L::Limit, p, static_cast<Qty>(1 + rng() % 50));
        else if (r < 8) book.cancel(1 + rng() % next);
        else if (r < 9) book.modify(1 + rng() % next, p, static_cast<Qty>(1 + rng() % 50));
        else book.add(next++, s, L::Market, 0, static_cast<Qty>(1 + rng() % 200));
    }
    const std::uint64_t after = support::allocation_count();
    CHECK_EQ(after - before, 0u);
    CHECK(c.n > 500'000);
}

// Differential fuzzing: the optimized book and the std::map reference must
// produce byte-identical event streams and identical book state.
template <class IdHash>
void differential_fuzz() {
    for (std::uint64_t seed : {1ull, 2ull, 3ull, 4ull, 5ull, 6ull}) {
        const BookConfig cfg{1, 2'000, 600};  // small pool -> exercises PoolExhausted
        Recorder ra, rb;
        OrderBook<Recorder, IdHash> fast(cfg, ra);
        support::ReferenceBook ref(cfg, rb);
        std::mt19937_64 rng(seed);
        OrderId next = 1;
        Price mid = 1000;
        for (int i = 0; i < 150'000; ++i) {
            if (rng() % 20 == 0) mid = std::clamp<Price>(mid + static_cast<Price>(rng() % 3) - 1, 50, 1950);
            const Side s = (rng() & 1) ? B : S;
            const Price px = mid + static_cast<Price>(rng() % 21) - 10;
            const Qty q = static_cast<Qty>(rng() % 30);  // includes 0 -> invalid
            const auto op = rng() % 100;
            if (op < 50) {
                const OrderType t = op < 44 ? L::Limit : (op < 47 ? L::IOC : L::Market);
                const OrderId id = (rng() % 50 == 0) ? 1 + rng() % next : next++;  // some duplicates
                const Price p = (rng() % 200 == 0) ? 5'000 : px;                     // some out-of-range
                fast.add(id, s, t, p, q);
                ref.add(id, s, t, p, q);
            } else if (op < 85) {
                const OrderId id = 1 + rng() % (next + 5);
                fast.cancel(id);
                ref.cancel(id);
            } else {
                const OrderId id = 1 + rng() % (next + 5);
                fast.modify(id, px, q);
                ref.modify(id, px, q);
            }
            if (ra.ev.size() != rb.ev.size() || !std::equal(ra.ev.begin(), ra.ev.end(), rb.ev.begin())) {
                CHECK(false);
                std::printf("  divergence at seed=%llu step=%d\n", static_cast<unsigned long long>(seed), i);
                return;
            }
            CHECK(fast.best_bid() == ref.best_bid());
            CHECK(fast.best_ask() == ref.best_ask());
            ra.clear();
            rb.clear();
        }
        CHECK_EQ(fast.order_count(), ref.order_count());
        for (Price p = 900; p <= 1100; ++p) {
            CHECK_EQ(fast.volume_at(B, p), ref.volume_at(B, p));
            CHECK_EQ(fast.volume_at(S, p), ref.volume_at(S, p));
        }
    }
}

TEST(differential_fuzz_vs_reference_book) {
    differential_fuzz<SequentialIdHash>();
    differential_fuzz<FibonacciHash>();
}

// Same oracle, now exercising the exchange-grade features: self-trade prevention
// (both modes), disclosed-quantity icebergs, IOC, market-order passivation, mass cancel.
TEST(differential_fuzz_stp_iceberg_passivation) {
    for (std::uint64_t seed : {11ull, 12ull, 13ull, 14ull}) {
        const BookConfig cfg{1, 400, 500};
        Recorder ra, rb;
        OrderBook fast(cfg, ra);
        support::ReferenceBook ref(cfg, rb);
        std::mt19937_64 rng(seed);
        OrderId next = 1;
        Price mid = 200;
        std::size_t stp_events = 0, reveals = 0, passivated = 0;
        for (int i = 0; i < 150'000; ++i) {
            if (rng() % 20 == 0) mid = std::clamp<Price>(mid + static_cast<Price>(rng() % 3) - 1, 30, 370);
            const auto op = rng() % 100;
            if (op < 55) {
                OrderSpec sp;
                sp.id = (rng() % 80 == 0) ? 1 + rng() % next : next++;
                sp.side = (rng() & 1) ? B : S;
                sp.qty = static_cast<Qty>(rng() % 60);
                sp.client = static_cast<TraderId>(rng() % 6);  // 0 = no STP; small set -> frequent self-matches
                sp.stp = (rng() & 1) ? StpMode::CancelActive : StpMode::CancelPassive;
                if (rng() % 3 == 0) sp.disclosed = static_cast<Qty>(1 + rng() % 15);
                const auto kind = rng() % 10;
                if (kind < 6) { sp.limit = mid + static_cast<Price>(rng() % 21) - 10; sp.remainder = Remainder::Rest; }
                else if (kind < 8) { sp.limit = mid + static_cast<Price>(rng() % 21) - 10; sp.remainder = Remainder::Cancel; }
                else {
                    // NSE-style market order: protection bound + passivation fallback at "LTP".
                    sp.limit = sp.side == B ? mid + 3 : mid - 3;
                    sp.remainder = Remainder::Passivate;
                    sp.fallback_price = mid;
                }
                sp.report_price = sp.limit;
                if (rng() % 2 == 0) { fast.submit(sp); ref.submit(sp); }
                else { fast.inject(sp); ref.inject(sp); }
            } else if (op < 82) {
                const OrderId id = 1 + rng() % (next + 5);
                fast.cancel(id); ref.cancel(id);
            } else if (op < 99) {
                const OrderId id = 1 + rng() % (next + 5);
                const Price px = mid + static_cast<Price>(rng() % 21) - 10;
                const Qty q = static_cast<Qty>(rng() % 60);
                fast.modify(id, px, q); ref.modify(id, px, q);
            } else if (rng() % 50 == 0) {
                fast.cancel_all(RejectReason::EndOfDay); ref.cancel_all(RejectReason::EndOfDay);
            }
            for (auto& e : ra.ev) {
                if (e.reason == RejectReason::SelfTrade) ++stp_events;
                if (e.reason == RejectReason::MarketToLimit) ++passivated;
                if (e.type == EventType::Trade && e.counter_leaves > 0) ++reveals;
            }
            if (ra.ev.size() != rb.ev.size() || !std::equal(ra.ev.begin(), ra.ev.end(), rb.ev.begin())) {
                CHECK(false);
                std::printf("  divergence at seed=%llu step=%d\n", static_cast<unsigned long long>(seed), i);
                for (std::size_t k = 0; k < std::max(ra.ev.size(), rb.ev.size()); ++k) {
                    if (k < ra.ev.size()) std::cout << "   fast " << ra.ev[k] << '\n';
                    if (k < rb.ev.size()) std::cout << "   ref  " << rb.ev[k] << '\n';
                }
                return;
            }
            CHECK(fast.best_bid() == ref.best_bid());
            CHECK(fast.best_ask() == ref.best_ask());
            if (fast.best_bid() && fast.best_ask()) CHECK(*fast.best_bid() < *fast.best_ask());  // never crossed
            ra.clear();
            rb.clear();
        }
        CHECK_EQ(fast.order_count(), ref.order_count());
        for (Price p = 1; p <= 400; ++p) {
            CHECK_EQ(fast.volume_at(B, p), ref.volume_at(B, p));
            CHECK_EQ(fast.volume_at(S, p), ref.volume_at(S, p));
        }
        CHECK(stp_events > 100);  // the fuzzer really does exercise each feature
        CHECK(passivated > 10);
        CHECK(reveals > 100);
    }
}

TEST(self_trade_prevention_modes) {
    Recorder r;
    OrderBook book(kCfg, r);
    OrderSpec a; a.id = 1; a.side = S; a.limit = 100; a.qty = 10; a.client = 7; a.report_price = 100;
    book.submit(a);
    OrderSpec b = a; b.id = 2; b.client = 8;
    book.submit(b);                               // other client, behind #1
    r.clear();
    OrderSpec t; t.id = 3; t.side = B; t.limit = 100; t.qty = 15; t.client = 7; t.report_price = 100;
    book.submit(t);                               // default CancelPassive: #1 cancelled, trade with #2
    CHECK_EQ(r.ev[1].type, EventType::Cancelled); CHECK_EQ(r.ev[1].id, 1u); CHECK_EQ(r.ev[1].reason, RejectReason::SelfTrade);
    CHECK_EQ(r.of(EventType::Trade)[0].counter_id, 2u);
    book.add(4, S, L::Limit, 101, 10, 9);
    r.clear();
    OrderSpec u; u.id = 5; u.side = B; u.limit = 101; u.qty = 5; u.client = 9; u.stp = StpMode::CancelActive; u.report_price = 101;
    book.submit(u);                               // CancelActive: incoming order cancelled, resting kept
    CHECK_EQ(r.ev.back().type, EventType::Cancelled); CHECK_EQ(r.ev.back().id, 5u);
    CHECK(book.find(4) != nullptr);
}

TEST(disclosed_quantity_reveals_slices_keeping_priority) {
    Recorder r;
    OrderBook book(kCfg, r);
    OrderSpec ice; ice.id = 1; ice.side = S; ice.limit = 100; ice.qty = 1000; ice.disclosed = 100; ice.report_price = 100;
    book.submit(ice);
    book.add(2, S, L::Limit, 100, 50);
    CHECK_EQ(book.volume_at(S, 100), 150u);       // only 100 of the 1000 is visible
    r.clear();
    book.add(3, B, L::Limit, 100, 250);
    auto t = r.of(EventType::Trade);
    // Slices of #1 keep #1's original priority ahead of #2.
    CHECK_EQ(t.size(), 3u);
    for (auto& e : t) CHECK_EQ(e.counter_id, 1u);
    CHECK_EQ(t.back().counter_leaves, 750u);
    CHECK_EQ(book.volume_at(S, 100), 100u);       // 50 of the current slice visible + #2's 50
}

TEST(market_order_passivation_rules) {
    // NSE CMTR54851: (a) remainder rests at best same-side price; (b) at LTP if both sides empty;
    // (c) cancelled if counter orders remain beyond the protection bound.
    Recorder r;
    OrderBook book(kCfg, r);
    book.add(1, S, L::Limit, 100, 5);
    book.add(2, B, L::Limit, 95, 5);
    OrderSpec m; m.id = 3; m.side = B; m.limit = 103; m.qty = 8; m.remainder = Remainder::Passivate; m.fallback_price = 100;
    book.submit(m);
    CHECK_EQ(r.ev.back().reason, RejectReason::MarketToLimit);
    CHECK_EQ(book.find(3)->price, 95);            // best bid on its own side
    book.cancel(2); book.cancel(3);
    OrderSpec m2 = m; m2.id = 4;
    book.submit(m2);
    CHECK_EQ(book.find(4)->price, 100);           // empty book -> LTP fallback
    book.cancel(4);
    book.add(5, S, L::Limit, 110, 5);
    OrderSpec m3 = m; m3.id = 6;
    book.submit(m3);                              // counter order exists only beyond 103
    CHECK_EQ(r.ev.back().reason, RejectReason::PriceProtection);
    CHECK(!book.find(6));
}

TEST(shared_store_across_books) {
    Recorder r1, r2;
    OrderStore<> store(100);
    OrderBook b1(BookConfig{1, 1000, 0, 1}, r1, store);
    OrderBook b2(BookConfig{1, 1000, 0, 2}, r2, store);
    b1.add(1, B, L::Limit, 10, 1);
    b2.add(1, B, L::Limit, 10, 1);                // exchange-wide unique ids
    CHECK_EQ(r2.ev.back().reason, RejectReason::DuplicateId);
    b2.cancel(1);                                 // belongs to book 1
    CHECK_EQ(r2.ev.back().reason, RejectReason::UnknownOrder);
    CHECK(b1.find(1) != nullptr);
    CHECK_EQ(store.pool.in_use(), 1u);
}

// The threaded engine must produce the same reports as driving the book directly.
TEST(threaded_engine_matches_direct_book) {
    const BookConfig cfg{1, 5'000, 50'000};
    std::vector<Command> cmds;
    std::mt19937_64 rng(99);
    OrderId next = 1;
    for (int i = 0; i < 200'000; ++i) {
        Command c{};
        const auto op = rng() % 10;
        c.side = (rng() & 1) ? B : S;
        c.price = 2'500 + static_cast<Price>(rng() % 30) - 15;
        c.qty = 1 + static_cast<Qty>(rng() % 20);
        if (op < 6) { c.type = Command::Type::Add; c.id = next++; c.ord_type = (op == 5) ? L::IOC : L::Limit; }
        else if (op < 9) { c.type = Command::Type::Cancel; c.id = 1 + rng() % next; }
        else { c.type = Command::Type::Modify; c.id = 1 + rng() % next; }
        cmds.push_back(c);
    }

    Recorder direct;
    {
        OrderBook book(cfg, direct);
        for (auto& c : cmds) {
            if (c.type == Command::Type::Add) book.add(c.id, c.side, c.ord_type, c.price, c.qty, c.trader);
            else if (c.type == Command::Type::Cancel) book.cancel(c.id);
            else book.modify(c.id, c.price, c.qty);
        }
    }

    auto engine = std::make_unique<MatchingEngine<1024, 4096>>(cfg);
    std::thread t([&] { engine->run(-1); });
    std::vector<ExecReport> got;
    got.reserve(direct.ev.size());
    auto drain = [&] { return engine->outbound().drain([&](const ExecReport& e) { got.push_back(e); }, 512); };
    for (auto& c : cmds) {
        while (!engine->inbound().try_push(c)) drain();
    }
    Command stop{};
    stop.type = Command::Type::Stop;
    while (!engine->inbound().try_push(stop)) drain();
    while (!engine->finished()) drain();
    t.join();
    while (drain() > 0) {}  // flush the whole backlog, not just one batch
    CHECK_EQ(engine->processed(), cmds.size());
    CHECK_EQ(got.size(), direct.ev.size());
    CHECK(std::equal(got.begin(), got.end(), direct.ev.begin(), direct.ev.end()));
}

int main(int argc, char** argv) { return meridian::test::run_all(argc > 1 ? argv[1] : nullptr); }
