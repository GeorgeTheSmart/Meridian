#pragma once
// Shared NSE test fixtures: a 3-instrument config spanning tick tiers, and a random
// full trading day (pre-open phases, auction, continuous session, close) as Commands.

#include <algorithm>
#include <cstdint>
#include <random>
#include <unordered_set>
#include <vector>

#include "meridian/nse/exchange.hpp"

namespace meridian::testfx {

inline nse::ExchangeConfig three() {
    nse::ExchangeConfig c;
    nse::InstrumentSpec a; a.symbol = "AAA"; a.prev_close = 245'50;  a.band_pct = 5;  c.instruments.push_back(a);   // tick 0.01
    nse::InstrumentSpec b; b.symbol = "BBB"; b.prev_close = 1420'00; b.band_pct = 10; c.instruments.push_back(b);   // tick 0.10
    nse::InstrumentSpec d; d.symbol = "CCC"; d.prev_close = 640'00;  d.band_pct = 20; d.lot = 1; c.instruments.push_back(d);
    c.max_orders = 200'000;
    c.max_stop_orders = 50'000;
    c.max_auction_orders = 10'000;
    return c;
}

// Index of each session command in random_day()'s output (fixed by construction).
struct RandomDayLayout {
    static constexpr std::size_t kBeginPreOpen = 0;
    static constexpr std::size_t kEndMarketEntry = 3001;
    static constexpr std::size_t kClosePreOpen = 5002;
    static constexpr std::size_t kAuction = 5053;
    static constexpr std::size_t kOpen = 5054;
};

inline std::vector<Command> random_day(std::uint64_t seed, std::size_t n_cont, const nse::ExchangeConfig& cfg) {
    using nse::Bands;
    using nse::Paise;
    using nse::SessionAction;
    constexpr Side B = Side::Buy;
    constexpr Side S = Side::Sell;
    using OT = OrderType;

    std::mt19937_64 rng(seed);
    std::vector<Command> out;
    OrderId next = 1;
    auto session = [&](SessionAction a) {
        Command c{};
        c.type = Command::Type::Session;
        c.session_action = static_cast<std::uint8_t>(a);
        out.push_back(c);
    };
    auto order = [&](bool preopen) {
        Command c{};
        c.instrument = static_cast<std::uint32_t>(rng() % (cfg.instruments.size() + (rng() % 50 == 0)));
        const auto& spec = cfg.instruments[c.instrument % cfg.instruments.size()];
        const Bands b = nse::compute_bands(spec);
        const Paise mid = spec.prev_close / b.tick * b.tick;
        const auto px = [&] { return std::clamp<Paise>(mid + (static_cast<Paise>(rng() % 41) - 20) * b.tick, b.lower, b.upper); };
        const auto op = rng() % 100;
        c.trader = static_cast<TraderId>(rng() % 20);
        if (op < 60) {
            c.type = Command::Type::Add;
            c.id = (rng() % 100 == 0) ? 1 + rng() % next : next++;
            c.side = (rng() & 1) ? B : S;
            c.qty = static_cast<Qty>(1 + rng() % 200);
            const auto k = rng() % 100;
            c.ord_type = k < 70 ? OT::Limit : k < 80 ? OT::Market : k < 90 ? OT::StopLimit : OT::StopMarket;
            if (preopen && rng() % 4) c.ord_type = (k & 1) ? OT::Limit : OT::Market;
            c.price = px();
            c.trigger = px();
            if (c.ord_type == OT::StopLimit) {
                if (c.side == B && c.trigger > c.price) std::swap(c.trigger, c.price);
                if (c.side == S && c.trigger < c.price) std::swap(c.trigger, c.price);
            }
            if (rng() % 10 == 0) c.validity = Validity::IOC;
            if (rng() % 8 == 0 && c.qty >= 10) c.disclosed = c.qty / 5;
            if (rng() % 2) c.stp = StpMode::CancelActive;
            if (rng() % 200 == 0) c.price += 1;  // off-tick
        } else if (op < 85) {
            c.type = Command::Type::Cancel;
            c.id = 1 + rng() % next;
        } else {
            c.type = Command::Type::Modify;
            c.id = 1 + rng() % next;
            c.price = px();
            c.trigger = px();
            c.qty = static_cast<Qty>(rng() % 200);
        }
        out.push_back(c);
    };
    session(SessionAction::BeginPreOpen);
    for (int i = 0; i < 3000; ++i) order(true);
    session(SessionAction::EndMarketOrderEntry);
    for (int i = 0; i < 2000; ++i) order(true);
    session(SessionAction::ClosePreOpenEntry);
    for (int i = 0; i < 50; ++i) order(true);  // all rejected: frozen
    session(SessionAction::RunOpeningAuction);
    session(SessionAction::OpenContinuous);
    for (std::size_t i = 0; i < n_cont; ++i) order(false);
    session(SessionAction::CloseMarket);
    return out;
}

// Give every Add a never-used-before id (random_day reuses ~1% of ids on purpose).
// Needed where order-id uniqueness is enforced differently, e.g. across shards.
inline void make_add_ids_unique(std::vector<Command>& cmds) {
    std::unordered_set<OrderId> seen;
    OrderId fresh = OrderId{1} << 40;
    for (Command& c : cmds)
        if (c.type == Command::Type::Add && !seen.insert(c.id).second) c.id = fresh++;
}

}  // namespace meridian::testfx
