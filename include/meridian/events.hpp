#pragma once
// Execution reports emitted by the order book.
//
// A single fixed-size POD is used for every event type so reports can be
// copied straight into a lock-free ring buffer slot without serialization.

#include <cstdint>
#include <type_traits>

#include "meridian/types.hpp"

namespace meridian {

enum class EventType : std::uint8_t {
    Accepted  = 0,  // order passed validation (sent before any fills)
    Rejected  = 1,  // order/cancel/modify failed validation; `reason` says why
    Trade     = 2,  // a fill: `id` is the aggressor, `counter_id` the resting order
    Cancelled = 3,  // order left the book unfilled (user cancel, IOC/market remainder, pool full)
    Modified  = 4,  // modify accepted (in-place reduce or cancel/replace), or market->limit passivation
    Triggered = 5,  // stop-loss order released from the stop book into the regular book
    AuctionTrade = 6,  // pre-open call-auction fill at the equilibrium price (id = buy, counter_id = sell)
};

struct ExecReport {
    EventType    type   = EventType::Accepted;
    Side         side   = Side::Buy;      // side of `id`
    RejectReason reason = RejectReason::None;
    OrderId      id         = 0;          // order the event is about (aggressor for trades)
    OrderId      counter_id = 0;          // resting order for trades, else 0
    Price        price      = 0;          // order price, or execution price for trades
    Qty          qty        = 0;          // order qty / fill qty / cancelled qty
    Qty          leaves     = 0;          // `id`'s remaining qty after this event
    Qty          counter_leaves = 0;      // resting order's remaining qty after a trade
    std::uint32_t instrument = 0;         // set by the multi-instrument exchange layer
    std::uint64_t ts = 0;                 // ingress timestamp propagated by the engine

    friend bool operator==(const ExecReport&, const ExecReport&) = default;
};

static_assert(std::is_trivially_copyable_v<ExecReport>);
static_assert(sizeof(ExecReport) == 56);

constexpr const char* to_string(EventType t) noexcept {
    switch (t) {
        case EventType::Accepted:  return "ACCEPTED";
        case EventType::Rejected:  return "REJECTED";
        case EventType::Trade:     return "TRADE";
        case EventType::Cancelled: return "CANCELLED";
        case EventType::Modified:  return "MODIFIED";
        case EventType::Triggered: return "TRIGGERED";
        case EventType::AuctionTrade: return "AUCTION_TRADE";
    }
    return "?";
}

// Static-polymorphism contract for anything that receives book events.
// No virtual dispatch on the hot path: the book is templated on its listener.
template <class L>
concept BookListener = requires(L& l, const ExecReport& r) { l.on_event(r); };

}  // namespace meridian
