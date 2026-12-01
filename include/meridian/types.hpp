#pragma once
// Core vocabulary types for Meridian.
//
// Prices are integer ticks (never floating point): exchanges quote on a fixed
// tick grid, integer comparisons are exact, and an integer tick maps directly
// to an array index in the price-level ladder.

#include <cstddef>
#include <cstdint>

namespace meridian {

using OrderId  = std::uint64_t;  // 0 is reserved (invalid / empty-slot sentinel)
using Price    = std::int64_t;   // integer ticks
using Qty      = std::uint32_t;  // lots
using TraderId = std::uint32_t;

enum class Side : std::uint8_t { Buy = 0, Sell = 1 };

enum class OrderType : std::uint8_t {
    Limit      = 0,  // match what crosses, rest the remainder
    Market     = 1,  // core book: match at any price, cancel the remainder (NSE layer: MPP + passivation)
    IOC        = 2,  // shorthand for Limit + Validity::IOC
    StopLimit  = 3,  // NSE "SL":   rests in the stop book until LTP reaches the trigger, then a limit order
    StopMarket = 4,  // NSE "SL-M": rests in the stop book until LTP reaches the trigger, then a market order
};

enum class Validity : std::uint8_t {
    Day = 0,  // rests until filled, cancelled, or end of day
    IOC = 1,  // immediate-or-cancel
};

// Self-trade prevention, as offered by NSE: the *active* (incoming) order chooses
// whether the active or the passive (resting) order is cancelled.
enum class StpMode : std::uint8_t {
    CancelPassive = 0,  // NSE default
    CancelActive  = 1,
};

// Reason code carried by Rejected / Cancelled / Modified events.
enum class RejectReason : std::uint8_t {
    None = 0,
    InvalidId,         // OrderId 0
    InvalidQty,        // qty == 0
    InvalidPrice,      // outside the configured tick range
    DuplicateId,       // id already known to the exchange
    UnknownOrder,      // cancel/modify for an id that is not open
    PoolExhausted,     // no free order node (capacity limit hit)
    // --- NSE layer
    UnknownInstrument,
    InvalidTick,       // price not a multiple of the instrument's tick size
    PriceBand,         // outside the day's price band (circuit limits)
    InvalidLot,        // qty not a multiple of the market lot
    InvalidDisclosedQty,
    InvalidTrigger,    // SL buy: trigger > limit, SL sell: trigger < limit
    NoLtp,             // market order before the security has traded today (MPP rule)
    SessionClosed,     // market closed / pre-open order book frozen
    NotAllowedInSession,  // order type not permitted in this (pre-open) phase
    UnsupportedOrderType,
    SelfTrade,         // "Order cancelled by the System - The order could have resulted in Self-trade"
    PriceProtection,   // market order remainder beyond the Market Price Protection band
    MarketToLimit,     // market order remainder passivated as a limit order (info, on Modified)
    EndOfDay,          // DAY order expired at market close
};

inline constexpr std::size_t kCacheLine = 64;

constexpr Side opposite(Side s) noexcept { return s == Side::Buy ? Side::Sell : Side::Buy; }

constexpr const char* to_string(Side s) noexcept { return s == Side::Buy ? "BUY" : "SELL"; }

constexpr const char* to_string(OrderType t) noexcept {
    switch (t) {
        case OrderType::Limit:  return "LIMIT";
        case OrderType::Market: return "MARKET";
        case OrderType::IOC:    return "IOC";
        case OrderType::StopLimit:  return "SL";
        case OrderType::StopMarket: return "SL-M";
    }
    return "?";
}

constexpr const char* to_string(RejectReason r) noexcept {
    switch (r) {
        case RejectReason::None:          return "NONE";
        case RejectReason::InvalidId:     return "INVALID_ID";
        case RejectReason::InvalidQty:    return "INVALID_QTY";
        case RejectReason::InvalidPrice:  return "INVALID_PRICE";
        case RejectReason::DuplicateId:   return "DUPLICATE_ID";
        case RejectReason::UnknownOrder:  return "UNKNOWN_ORDER";
        case RejectReason::PoolExhausted: return "POOL_EXHAUSTED";
        case RejectReason::UnknownInstrument:   return "UNKNOWN_INSTRUMENT";
        case RejectReason::InvalidTick:         return "INVALID_TICK";
        case RejectReason::PriceBand:           return "OUTSIDE_PRICE_BAND";
        case RejectReason::InvalidLot:          return "INVALID_LOT";
        case RejectReason::InvalidDisclosedQty: return "INVALID_DISCLOSED_QTY";
        case RejectReason::InvalidTrigger:      return "INVALID_TRIGGER";
        case RejectReason::NoLtp:               return "NO_LTP";
        case RejectReason::SessionClosed:       return "SESSION_CLOSED";
        case RejectReason::NotAllowedInSession: return "NOT_ALLOWED_IN_SESSION";
        case RejectReason::UnsupportedOrderType:return "UNSUPPORTED_ORDER_TYPE";
        case RejectReason::SelfTrade:           return "SELF_TRADE";
        case RejectReason::PriceProtection:     return "PRICE_PROTECTION";
        case RejectReason::MarketToLimit:       return "MARKET_TO_LIMIT";
        case RejectReason::EndOfDay:            return "END_OF_DAY";
    }
    return "?";
}

}  // namespace meridian
