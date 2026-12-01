#pragma once
// Multi-shard exchange: N pinned, single-writer ExchangeEngines, each owning a disjoint
// group of symbols, behind one gateway-side router.
//
//                          ┌─▶ [SPSC] ─▶ shard 0 (core 2): RELIANCE, INFY, ...  ─▶ [SPSC] ─┐
//   gateway ── route() ────┼─▶ [SPSC] ─▶ shard 1 (core 3): TCS, HDFCBANK, ...   ─▶ [SPSC] ─┼─▶ poll()
//   (fan-out)              └─▶ [SPSC] ─▶ shard 2 (core 4): ...                   ─▶ [SPSC] ─┘  (fan-in)
//
//  * Partitioning by instrument keeps the single-writer property per book: an order only
//    ever interacts with orders in the same instrument, so shards share nothing (no locks,
//    no cross-core traffic except the rings). Every order-entry message names its
//    instrument, so routing is one array lookup -- no order-id -> shard table.
//  * Session commands (pre-open, auction, open, close) and engine control (Snapshot, Stop)
//    go to every shard. A broadcast is all-or-nothing: it is pushed only when every ring
//    has room (SpscRing::can_push), so one full shard never leaves the shards in
//    different sessions.
//  * Fan-in drains the out rings round-robin with a per-shard batch limit, so a busy shard
//    cannot starve a quiet one, and maps local instrument ids back to global ones.
//  * Ordering: within a shard (hence within an instrument) events come out in exactly the
//    single-engine order. Across shards there is no total order and none is needed: the
//    shards are independent state machines. A consumer that wants one stamps a sequence
//    number after the fan-in (the market-data publisher does).
//  * Each shard journals and snapshots into its own directory, and shards recover in
//    parallel.
//  * Not handled here: order-id uniqueness *across* shards (each shard only sees its own
//    ids). The TCP order gateway enforces it exchange-wide (net/order_gateway.hpp).
//
// Threading: route()/poll()/start()/stop() are called from one gateway thread. Each
// engine runs on its own thread.

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <exception>
#include <memory>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "meridian/engine.hpp"
#include "meridian/nse/exchange.hpp"

namespace meridian {

enum class RouteStatus : std::uint8_t {
    Ok,
    Backpressure,       // a target ring is full: nothing was pushed, retry after draining
    UnknownInstrument,  // no shard owns this instrument id
};

// Greedy longest-processing-time-first partitioning: hand out instruments heaviest first
// (weight = expected message rate) to the currently lightest shard. Within 4/3 of the
// optimal makespan. A single symbol hotter than total/shards cannot be balanced: one
// book has one writer, so that shard is the ceiling.
[[nodiscard]] inline std::vector<std::uint32_t> balance_by_weight(const std::vector<double>& weights,
                                                                  std::uint32_t shards) {
    if (shards == 0) throw std::invalid_argument("balance_by_weight: shards == 0");
    std::vector<std::size_t> order(weights.size());
    std::iota(order.begin(), order.end(), std::size_t{0});
    std::stable_sort(order.begin(), order.end(), [&](std::size_t a, std::size_t b) { return weights[a] > weights[b]; });
    std::vector<double> load(shards, 0.0);
    std::vector<std::uint32_t> out(weights.size(), 0);
    for (const std::size_t i : order) {
        const auto s = static_cast<std::uint32_t>(std::min_element(load.begin(), load.end()) - load.begin());
        out[i] = s;
        load[s] += weights[i];
    }
    return out;
}

template <std::size_t InCap = (1u << 16), std::size_t OutCap = (1u << 17)>
class ShardedExchange {
    struct Route {
        std::uint32_t shard;
        std::uint32_t local;
    };

public:
    using Engine = nse::ExchangeEngine<InCap, OutCap>;

    // `assignment[i]` = shard of global instrument i; empty = round-robin. Capacities in
    // `cfg` (max_orders, ...) apply to each shard.
    ShardedExchange(const nse::ExchangeConfig& cfg, std::uint32_t shards, std::vector<std::uint32_t> assignment = {}) {
        if (shards == 0) throw std::invalid_argument("ShardedExchange: shards == 0");
        const std::size_t n = cfg.instruments.size();
        if (assignment.empty()) {
            assignment.resize(n);
            for (std::size_t i = 0; i < n; ++i) assignment[i] = static_cast<std::uint32_t>(i % shards);
        }
        if (assignment.size() != n) throw std::invalid_argument("ShardedExchange: assignment size != instruments");

        std::vector<nse::ExchangeConfig> per(shards);
        local_to_global_.resize(shards);
        routes_.resize(n);
        for (std::size_t i = 0; i < n; ++i) {
            const std::uint32_t s = assignment[i];
            if (s >= shards) throw std::invalid_argument("ShardedExchange: assignment out of range");
            routes_[i] = {s, static_cast<std::uint32_t>(per[s].instruments.size())};
            per[s].instruments.push_back(cfg.instruments[i]);
            local_to_global_[s].push_back(static_cast<std::uint32_t>(i));
        }
        for (std::uint32_t s = 0; s < shards; ++s) {
            if (per[s].instruments.empty())
                throw std::invalid_argument("ShardedExchange: shard " + std::to_string(s) + " has no instruments");
            per[s].max_orders = cfg.max_orders;
            per[s].max_stop_orders = cfg.max_stop_orders;
            per[s].max_auction_orders = cfg.max_auction_orders;
            engines_.push_back(std::make_unique<Engine>(per[s]));
        }
    }

    ~ShardedExchange() {
        if (running_) stop([](const ExecReport&) {});
    }

    ShardedExchange(const ShardedExchange&) = delete;
    ShardedExchange& operator=(const ShardedExchange&) = delete;

    [[nodiscard]] std::uint32_t shard_count() const noexcept { return static_cast<std::uint32_t>(engines_.size()); }
    [[nodiscard]] std::size_t instrument_count() const noexcept { return routes_.size(); }
    [[nodiscard]] std::uint32_t shard_of(std::uint32_t instrument) const { return routes_.at(instrument).shard; }
    [[nodiscard]] std::uint32_t local_id(std::uint32_t instrument) const { return routes_.at(instrument).local; }
    [[nodiscard]] const std::vector<std::uint32_t>& instruments_of(std::uint32_t shard) const {
        return local_to_global_.at(shard);
    }
    [[nodiscard]] Engine& shard(std::uint32_t s) { return *engines_.at(s); }
    [[nodiscard]] bool running() const noexcept { return running_; }

    // Recover every shard from base.dir/shard-<i> in parallel, then journal from now on.
    // Call before start().
    std::vector<RecoveryReport> enable_durability(const DurabilityOptions& base) {
        std::vector<RecoveryReport> out(engines_.size());
        std::vector<std::exception_ptr> errors(engines_.size());
        std::vector<std::thread> workers;
        for (std::size_t s = 0; s < engines_.size(); ++s) {
            workers.emplace_back([&, s] {
                try {
                    DurabilityOptions o = base;
                    o.dir = base.dir / ("shard-" + std::to_string(s));
                    out[s] = engines_[s]->enable_durability(o);
                } catch (...) {
                    errors[s] = std::current_exception();
                }
            });
        }
        for (auto& w : workers) w.join();
        for (auto& e : errors)
            if (e) std::rethrow_exception(e);
        return out;
    }

    // One matching thread per shard; cpus[s] pins shard s (missing / -1 = unpinned).
    void start(const std::vector<int>& cpus = {}) {
        if (running_) return;
        for (std::size_t s = 0; s < engines_.size(); ++s) {
            const int cpu = s < cpus.size() ? cpus[s] : -1;
            threads_.emplace_back([e = engines_[s].get(), cpu] { e->run(cpu); });
        }
        running_ = true;
    }

    // Stop every shard, delivering all remaining reports to on_report. (An engine that is
    // blocked on a full out ring cannot see Stop, so the fan-in keeps draining meanwhile.)
    template <class F>
    void stop(F&& on_report) {
        if (!running_) return;
        const Command stop_cmd = Engine::control(Command::Type::Stop);
        while (broadcast(stop_cmd) != RouteStatus::Ok) poll(on_report);
        for (;;) {
            bool all = true;
            for (const auto& e : engines_) all = all && e->finished();
            if (all) break;
            poll(on_report);
        }
        for (auto& t : threads_) t.join();
        threads_.clear();
        while (poll(on_report) > 0) {
        }
        running_ = false;
    }

    // ---------------------------------------------------------------- fan-out
    // Order entry goes to the owning shard (instrument id rewritten to the shard-local id);
    // everything else is broadcast.
    RouteStatus route(const Command& c) noexcept {
        switch (c.type) {
            case Command::Type::Add:
            case Command::Type::Cancel:
            case Command::Type::Modify: {
                if (c.instrument >= routes_.size()) [[unlikely]] return RouteStatus::UnknownInstrument;
                const Route r = routes_[c.instrument];
                const bool ok = engines_[r.shard]->inbound().try_push_with([&](Command& slot) noexcept {
                    slot = c;
                    slot.instrument = r.local;
                    return true;
                });
                return ok ? RouteStatus::Ok : RouteStatus::Backpressure;
            }
            default:
                return broadcast(c);
        }
    }

    // All shards or none.
    RouteStatus broadcast(const Command& c) noexcept {
        for (auto& e : engines_)
            if (!e->inbound().can_push()) return RouteStatus::Backpressure;
        for (auto& e : engines_) {
            [[maybe_unused]] const bool ok = e->inbound().try_push(c);
            assert(ok && "can_push() guaranteed room");
        }
        return RouteStatus::Ok;
    }

    // Ask every shard to write a state image at this point of its command stream.
    RouteStatus snapshot() noexcept { return broadcast(Engine::control(Command::Type::Snapshot)); }

    // ----------------------------------------------------------------- fan-in
    // Drain up to max_per_shard reports from each shard, round-robin, into
    // on_report(const ExecReport&) with global instrument ids. Returns the count.
    template <class F>
    std::size_t poll(F&& on_report, std::size_t max_per_shard = 256) {
        const std::size_t n = engines_.size();
        std::size_t total = 0;
        for (std::size_t k = 0; k < n; ++k) {
            const std::size_t s = (start_ + k) % n;
            const auto& map = local_to_global_[s];
            total += engines_[s]->outbound().drain(
                [&](const ExecReport& r) {
                    ExecReport g = r;
                    if (r.instrument < map.size()) g.instrument = map[r.instrument];
                    on_report(static_cast<const ExecReport&>(g));
                },
                max_per_shard);
        }
        start_ = (start_ + 1) % n;
        return total;
    }

private:
    std::vector<std::unique_ptr<Engine>> engines_;
    std::vector<Route> routes_;                               // global instrument -> (shard, local id)
    std::vector<std::vector<std::uint32_t>> local_to_global_;  // per shard: local id -> global id
    std::vector<std::thread> threads_;
    std::size_t start_ = 0;
    bool running_ = false;
};

}  // namespace meridian
