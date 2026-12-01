// Walkthrough of the order book: builds a small book, crosses the spread,
// cancels, modifies, and prints every execution report plus the depth ladder.

#include <cstdio>

#include "meridian/order_book.hpp"

using namespace meridian;

namespace {

struct Printer {
    void on_event(const ExecReport& e) {
        switch (e.type) {
            case EventType::Trade:
                std::printf("  TRADE      taker=%-3llu maker=%-3llu %-4s %u @ %lld  (taker leaves %u, maker leaves %u)\n",
                            ull(e.id), ull(e.counter_id), to_string(e.side), e.qty, ll(e.price), e.leaves,
                            e.counter_leaves);
                break;
            case EventType::Rejected:
                std::printf("  REJECTED   id=%-3llu reason=%s\n", ull(e.id), to_string(e.reason));
                break;
            default:
                std::printf("  %-10s id=%-3llu %-4s %u @ %lld%s%s\n", to_string(e.type), ull(e.id), to_string(e.side),
                            e.qty, ll(e.price), e.reason != RejectReason::None ? "  reason=" : "",
                            e.reason != RejectReason::None ? to_string(e.reason) : "");
        }
    }
    static unsigned long long ull(std::uint64_t v) { return static_cast<unsigned long long>(v); }
    static long long ll(std::int64_t v) { return static_cast<long long>(v); }
};

template <class Book>
void print_book(const Book& book) {
    std::printf("\n      BID qty (orders) |  price  | ASK qty (orders)\n");
    std::printf("  --------------------+---------+-----------------\n");
    Price asks[5];
    std::uint64_t aq[5];
    std::uint32_t ac[5];
    int na = 0;
    book.for_each_level(Side::Sell, 5, [&](Price p, std::uint64_t q, std::uint32_t c) {
        asks[na] = p; aq[na] = q; ac[na] = c; ++na;
    });
    for (int i = na - 1; i >= 0; --i)
        std::printf("                      | %7lld | %6llu (%u)\n", static_cast<long long>(asks[i]),
                    static_cast<unsigned long long>(aq[i]), ac[i]);
    book.for_each_level(Side::Buy, 5, [&](Price p, std::uint64_t q, std::uint32_t c) {
        std::printf("       %6llu (%u)     | %7lld |\n", static_cast<unsigned long long>(q), c,
                    static_cast<long long>(p));
    });
    std::printf("\n");
}

}  // namespace

int main() {
    Printer out;
    OrderBook book(BookConfig{1, 100'000, 1'000}, out);

    std::puts("== 1. Build a book");
    book.add(1, Side::Buy, OrderType::Limit, 9'990, 100);
    book.add(2, Side::Buy, OrderType::Limit, 9'995, 50);
    book.add(3, Side::Buy, OrderType::Limit, 9'995, 75);
    book.add(4, Side::Sell, OrderType::Limit, 10'005, 60);
    book.add(5, Side::Sell, OrderType::Limit, 10'010, 200);
    book.add(6, Side::Sell, OrderType::Limit, 10'005, 40);
    print_book(book);

    std::puts("== 2. Aggressive buy 120 @ 10010 sweeps 10005 (FIFO: #4 then #6) then part of 10010");
    book.add(7, Side::Buy, OrderType::Limit, 10'010, 120);
    print_book(book);

    std::puts("== 3. Market sell 100 hits best bids (#2 then #3 by time priority)");
    book.add(8, Side::Sell, OrderType::Market, 0, 100);
    print_book(book);

    std::puts("== 4. Modify #1 down to 40 (keeps priority), cancel #5, IOC buy that partially fills");
    book.modify(1, 9'990, 40);
    book.cancel(5);
    book.add(9, Side::Sell, OrderType::Limit, 10'020, 10);
    book.add(10, Side::Buy, OrderType::IOC, 10'020, 25);
    print_book(book);

    std::puts("== 5. Validation");
    book.add(1, Side::Buy, OrderType::Limit, 9'000, 1);    // duplicate id
    book.add(11, Side::Buy, OrderType::Limit, 0, 1);       // price out of range
    book.cancel(999);                                      // unknown order
    return 0;
}
