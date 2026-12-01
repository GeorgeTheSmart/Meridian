#pragma once
// NSE instrument reference data: tick size table, daily price bands, market lot.
//
// All exchange-facing prices are integer *paise* (Rs 1 = 100 paise). Inside the
// order book prices are *tick indices* (paise / tick), so the flat price ladder
// has exactly one slot per legal price.
//
// Price bands are what make the flat-array ladder the right data structure for
// NSE: every order must lie inside [lower circuit, upper circuit], so the ladder
// is bounded, e.g. +/-20% of Rs 2,500 at a Rs 0.10 tick = 10,001 levels.

#include <cstdint>
#include <stdexcept>
#include <string>

#include "meridian/types.hpp"

namespace meridian::nse {

using Paise = Price;

// NSE Capital Market tick sizes, circular NSE/CMTR/67133 (effective 15 Apr 2025;
// the exchange re-evaluates each security's tick size monthly on its reference price).
//   below Rs 250 -> 0.01 | 250-1,000 -> 0.05 | >1,000-5,000 -> 0.10
//   >5,000-10,000 -> 0.50 | >10,000-20,000 -> 1.00 | >20,000 -> 5.00
constexpr Paise nse_tick_size(Paise reference_price) noexcept {
    if (reference_price < 250'00) return 1;
    if (reference_price <= 1'000'00) return 5;
    if (reference_price <= 5'000'00) return 10;
    if (reference_price <= 10'000'00) return 50;
    if (reference_price <= 20'000'00) return 100;
    return 500;
}

struct InstrumentSpec {
    std::string   symbol;
    Paise         prev_close = 0;   // base price: centre of the price band, tie-break for the opening auction
    std::uint32_t band_pct   = 20;  // daily price band (circuit limit), e.g. 2 / 5 / 10 / 20 %
    Paise         tick       = 0;   // 0 = derive from nse_tick_size(prev_close)
    Qty           lot        = 1;   // market lot (1 for cash equities)
    std::uint32_t mpp_bps    = 500; // Market Price Protection band X% in basis points. NSE publishes the
                                    // actual X% separately (CMTR54851); this is a configurable placeholder.
    bool          pre_open   = true;  // participates in the pre-open call auction
};

struct Bands {
    Paise tick;
    Paise lower;  // lower circuit (inclusive), multiple of tick
    Paise upper;  // upper circuit (inclusive), multiple of tick
};

inline Bands compute_bands(const InstrumentSpec& s) {
    if (s.prev_close <= 0) throw std::invalid_argument("InstrumentSpec: prev_close must be > 0");
    if (s.band_pct == 0 || s.band_pct >= 100) throw std::invalid_argument("InstrumentSpec: band_pct out of range");
    if (s.lot == 0) throw std::invalid_argument("InstrumentSpec: lot must be > 0");
    const Paise tick = s.tick > 0 ? s.tick : nse_tick_size(s.prev_close);
    const Paise raw_lo = s.prev_close * static_cast<Paise>(100 - s.band_pct);  // x100
    const Paise raw_hi = s.prev_close * static_cast<Paise>(100 + s.band_pct);  // x100
    const Paise lo_ceil = (raw_lo + 99) / 100;
    const Paise hi_floor = raw_hi / 100;
    Bands b{tick, (lo_ceil + tick - 1) / tick * tick, hi_floor / tick * tick};
    if (b.lower < tick) b.lower = tick;
    if (b.upper < b.lower) throw std::invalid_argument("InstrumentSpec: empty price band");
    return b;
}

// Format paise as rupees, e.g. 245050 -> "2450.50". Not used on the hot path.
inline std::string format_rupees(Paise p) {
    const bool neg = p < 0;
    if (neg) p = -p;
    std::string frac = std::to_string(p % 100);
    if (frac.size() < 2) frac.insert(0, "0");
    return (neg ? "-" : "") + std::to_string(p / 100) + "." + frac;
}

}  // namespace meridian::nse
