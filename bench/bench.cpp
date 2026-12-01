// Meridian benchmark suite.
//
//   1. Book throughput        : replay N commands through a fresh OrderBook (single thread).
//   2. Per-operation latency  : rdtsc around every call, percentiles per message type.
//   3. Zero-allocation proof  : global operator new is instrumented; must not move.
//   4. Baseline comparison    : identical workload through a std::map/std::list/unordered_map book.
//   5. Threaded pipeline      : binary wire stream -> gateway thread decode -> SPSC ring ->
//                               pinned matching thread -> SPSC ring -> gateway drains reports.
//                               (a) max throughput, (b) paced load for wire-to-report latency.
//
// Usage: meridian_bench [num_commands=2000000] [seed=42]

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <x86intrin.h>
#endif

#include "alloc_counter.hpp"
#include "meridian/engine.hpp"
#include "meridian/order_book.hpp"
#include "meridian/protocol.hpp"
#include "reference_book.hpp"
#include "meridian/nse/exchange.hpp"
#include "nse_workload.hpp"
#include "workload.hpp"

using namespace meridian;

namespace {

// ------------------------------------------------------------------ timing
inline std::uint64_t ticks() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    return __rdtsc();
#else
    return now_ns();
#endif
}

double calibrate_ns_per_tick() {
    const auto t0 = std::chrono::steady_clock::now();
    const std::uint64_t c0 = ticks();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const std::uint64_t c1 = ticks();
    const auto t1 = std::chrono::steady_clock::now();
    return std::chrono::duration<double, std::nano>(t1 - t0).count() / static_cast<double>(c1 - c0);
}

struct Pct {
    double p50, p90, p99, p999, p9999, max, mean;
};

Pct percentiles(std::vector<double>& v) {
    if (v.empty()) return {};
    std::sort(v.begin(), v.end());
    auto at = [&](double q) { return v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))]; };
    double sum = 0;
    for (double x : v) sum += x;
    return {at(0.50), at(0.90), at(0.99), at(0.999), at(0.9999), v.back(), sum / static_cast<double>(v.size())};
}

void print_pct_row(const char* name, std::size_t n, const Pct& p) {
    std::printf("  %-14s %10zu %8.0f %8.0f %8.0f %8.0f %9.0f %10.0f\n", name, n, p.p50, p.p90, p.p99, p.p999, p.p9999,
                p.max);
}

void print_pct_header() {
    std::printf("  %-14s %10s %8s %8s %8s %8s %9s %10s\n", "op", "count", "p50", "p90", "p99", "p99.9", "p99.99",
                "max (ns)");
}

// ------------------------------------------------------------------ listeners
struct SinkListener {
    std::uint64_t events = 0;
    std::uint64_t traded = 0;
    void on_event(const ExecReport& e) noexcept {
        ++events;
        if (e.type == EventType::Trade) traded += e.qty;
    }
};

template <class Book>
inline void apply(Book& book, const Command& c) {
    switch (c.type) {
        case Command::Type::Add:    book.add(c.id, c.side, c.ord_type, c.price, c.qty, c.trader); break;
        case Command::Type::Cancel: book.cancel(c.id); break;
        case Command::Type::Modify: book.modify(c.id, c.price, c.qty); break;
        default:                    break;
    }
}

template <template <class> class BookT>
double replay_seconds(const std::vector<Command>& cmds, const BookConfig& bc, SinkListener& sink) {
    BookT<SinkListener> book(bc, sink);
    const auto t0 = std::chrono::steady_clock::now();
    for (const Command& c : cmds) apply(book, c);
    const auto t1 = std::chrono::steady_clock::now();
    return std::chrono::duration<double>(t1 - t0).count();
}

template <class L>
using FastBook = OrderBook<L>;
template <class L>
using FastBookFib = OrderBook<L, FibonacciHash>;
template <class L>
using RefBook = support::ReferenceBook<L>;

const char* op_name(const Command& c) {
    if (c.type == Command::Type::Cancel) return "cancel";
    if (c.type == Command::Type::Modify) return "modify";
    switch (c.ord_type) {
        case OrderType::Limit:  return "add_limit";
        case OrderType::Market: return "add_market";
        case OrderType::IOC:    return "add_ioc";
        default:                return "?";
    }
}

// ------------------------------------------------------------------ pipeline
struct PipelineResult {
    double seconds = 0;
    std::uint64_t commands = 0;
    std::uint64_t events = 0;
    bool engine_pinned = false;
    bool gateway_pinned = false;
    std::vector<double> latency_ns;  // wire-decode -> first exec report back at gateway
};

template <class Engine, class Config>
PipelineResult run_pipeline(const std::vector<std::byte>& wire, std::size_t n_cmds, const Config& bc,
                            double pace_interval_ns /* 0 = flat out */) {
    auto engine = std::make_unique<Engine>(bc);
    const unsigned ncpu = std::max(1u, std::thread::hardware_concurrency());
    const int engine_cpu = ncpu > 1 ? 1 : -1;
    std::thread eng([&] { engine->run(engine_cpu); });

    PipelineResult res;
    res.gateway_pinned = pin_current_thread(0);
    const bool paced = pace_interval_ns > 0;
    if (paced) res.latency_ns.reserve(n_cmds);

    std::uint64_t last_ts = ~0ull;
    auto drain = [&] {
        return engine->outbound().drain(
            [&](const ExecReport& e) {
                ++res.events;
                if (paced && e.ts != last_ts) {  // first report for a new command
                    last_ts = e.ts;
                    res.latency_ns.push_back(static_cast<double>(now_ns() - e.ts));
                }
            },
            1024);
    };

    std::size_t off = 0;
    std::uint64_t sent = 0;
    const std::uint64_t start = now_ns();
    while (off < wire.size()) {
        if (paced) {
            const std::uint64_t target = start + static_cast<std::uint64_t>(static_cast<double>(sent) * pace_interval_ns);
            while (now_ns() < target) drain();
        }
        const bool pushed = engine->inbound().try_push_with([&](Command& slot) noexcept {
            const auto r = wire::decode(wire.data() + off, wire.size() - off, slot);  // decode in place into the slot
            if (r.status != wire::DecodeStatus::Ok) return false;
            slot.ts = now_ns();
            off += r.consumed;
            return true;
        });
        if (pushed) ++sent;
        if (!pushed || (sent & 31) == 0) drain();
    }
    Command stop{};
    stop.type = Command::Type::Stop;
    while (!engine->inbound().try_push(stop)) drain();
    while (!engine->finished()) drain();
    eng.join();
    while (drain() > 0) {}  // flush the whole backlog
    res.seconds = static_cast<double>(now_ns() - start) / 1e9;
    res.commands = engine->processed();
    res.engine_pinned = engine->pinned();
    return res;
}

// Platform noise floor: spin on each core reading the clock and record the
// longest gap. On a tuned bare-metal box (isolcpus, nohz_full, performance
// governor) the worst gap is a few microseconds; on shared cloud VMs it is often
// milliseconds. Tail-latency numbers below can never be better than this.
void report_noise_floor() {
    const unsigned ncpu = std::min(2u, std::max(1u, std::thread::hardware_concurrency()));
    std::vector<std::uint64_t> worst(ncpu), stalls(ncpu);
    std::vector<std::thread> ts;
    for (unsigned c = 0; c < ncpu; ++c) {
        ts.emplace_back([&, c] {
            pin_current_thread(static_cast<int>(c));
            std::uint64_t prev = now_ns();
            const std::uint64_t end = prev + 1'000'000'000ull;
            std::uint64_t w = 0, k = 0;
            for (;;) {
                const std::uint64_t t = now_ns();
                const std::uint64_t g = t - prev;
                if (g > w) w = g;
                if (g > 10'000) ++k;
                prev = t;
                if (t > end) break;
            }
            worst[c] = w;
            stalls[c] = k;
        });
    }
    for (auto& t : ts) t.join();
    std::printf("[0] Platform noise floor (1 s idle spin per core, no engine code running)\n");
    for (unsigned c = 0; c < ncpu; ++c)
        std::printf("  cpu%u: worst stall %8.1f us, stalls > 10 us: %llu/s\n", c, static_cast<double>(worst[c]) / 1e3,
                    static_cast<unsigned long long>(stalls[c]));
    std::printf("\n");
}

}  // namespace

int main(int argc, char** argv) {
    const std::size_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 2'000'000;
    const std::uint64_t seed = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 42;
    const BookConfig bc{1, 200'000, 1'000'000};

    std::printf("Meridian benchmark  (commands=%zu seed=%llu, hw threads=%u)\n\n", n,
                static_cast<unsigned long long>(seed), std::thread::hardware_concurrency());

    report_noise_floor();

    // ------------------------------------------------------------------ workload
    bench::WorkloadStats ws;
    const auto cmds = bench::generate_workload({n, seed, 100'000, 20'000}, bc, ws);
    std::printf("Workload: %zu passive adds, %zu aggressive limits, %zu IOC, %zu market, %zu cancels, %zu modifies\n",
                ws.adds, ws.aggressive, ws.ioc, ws.market, ws.cancels, ws.modifies);
    std::printf("          %zu trades generated, peak resting orders %zu\n\n", ws.trades, ws.max_live);

    // ------------------------------------------------------------------ 1. throughput
    std::printf("[1] Single-thread book throughput (best of 5 replays, fresh book each)\n");
    double best_fast = 1e9, best_ref = 1e9;
    std::uint64_t events = 0;
    for (int r = 0; r < 5; ++r) {
        SinkListener s;
        best_fast = std::min(best_fast, replay_seconds<FastBook>(cmds, bc, s));
        events = s.events;
    }
    std::printf("  Meridian (default, sequential id hash)          : %7.2f M msgs/s   %6.1f ns/msg   (%llu exec reports)\n",
                static_cast<double>(n) / best_fast / 1e6, best_fast * 1e9 / static_cast<double>(n),
                static_cast<unsigned long long>(events));

    double best_fib = 1e9;
    for (int r = 0; r < 5; ++r) {
        SinkListener s;
        best_fib = std::min(best_fib, replay_seconds<FastBookFib>(cmds, bc, s));
    }
    std::printf("  Meridian (Fibonacci id hash, for untrusted ids) : %7.2f M msgs/s   %6.1f ns/msg\n",
                static_cast<double>(n) / best_fib / 1e6, best_fib * 1e9 / static_cast<double>(n));

    // ------------------------------------------------------------------ 4. baseline
    for (int r = 0; r < 3; ++r) {
        SinkListener s;
        best_ref = std::min(best_ref, replay_seconds<RefBook>(cmds, bc, s));
    }
    std::printf("  std::map/std::list/unordered_map baseline book  : %7.2f M msgs/s   %6.1f ns/msg\n", static_cast<double>(n) / best_ref / 1e6,
                best_ref * 1e9 / static_cast<double>(n));
    std::printf("  speed-up vs baseline                            : %.1fx\n\n", best_ref / best_fast);

    // ------------------------------------------------------------------ 2+3. latency & allocations
    std::printf("[2] Per-message latency, single thread (rdtsc around each call, incl. ~%s timer overhead)\n",
                "10-20ns");
    const double ns_per_tick = calibrate_ns_per_tick();
    {
        SinkListener s;
        OrderBook<SinkListener> book(bc, s);
        std::vector<double> lat;
        lat.resize(cmds.size());
        const std::uint64_t allocs_before = support::allocation_count();
        for (std::size_t i = 0; i < cmds.size(); ++i) {
            const std::uint64_t t0 = ticks();
            apply(book, cmds[i]);
            const std::uint64_t t1 = ticks();
            lat[i] = static_cast<double>(t1 - t0) * ns_per_tick;
        }
        const std::uint64_t allocs_after = support::allocation_count();

        print_pct_header();
        for (const char* name : {"add_limit", "add_ioc", "add_market", "cancel", "modify"}) {
            std::vector<double> sub;
            for (std::size_t i = 0; i < cmds.size(); ++i)
                if (std::string(op_name(cmds[i])) == name) sub.push_back(lat[i]);
            const Pct p = percentiles(sub);
            print_pct_row(name, sub.size(), p);
        }
        Pct all = percentiles(lat);
        print_pct_row("ALL", cmds.size(), all);
        std::printf("  mean %.1f ns\n\n", all.mean);

        std::printf("[3] Heap allocations during the %zu-message hot loop: %llu %s\n\n", cmds.size(),
                    static_cast<unsigned long long>(allocs_after - allocs_before),
                    allocs_after == allocs_before ? "(zero-allocation hot path verified)" : "(!!)");
    }

    // ------------------------------------------------------------------ 5. pipeline
    std::vector<std::byte> wire_buf;
    wire_buf.reserve(cmds.size() * wire::kAddLen);
    for (const Command& c : cmds) wire::encode(wire_buf, c);

    std::printf("[5a] Threaded pipeline, max throughput (wire decode -> SPSC -> pinned matcher -> SPSC)\n");
    {
        auto r = run_pipeline<MatchingEngine<>>(wire_buf, cmds.size(), bc, 0);
        std::printf("  integrity: %llu reports vs %llu from single-thread replay -> %s\n",
                    static_cast<unsigned long long>(r.events), static_cast<unsigned long long>(events),
                    r.events == events ? "match" : "MISMATCH");
        std::printf("  %llu commands, %llu reports in %.3f s  ->  %.2f M msgs/s  (engine pinned: %s, gateway pinned: %s)\n\n",
                    static_cast<unsigned long long>(r.commands), static_cast<unsigned long long>(r.events), r.seconds,
                    static_cast<double>(r.commands) / r.seconds / 1e6, r.engine_pinned ? "yes" : "no",
                    r.gateway_pinned ? "yes" : "no");
    }

    std::printf("[5b] Threaded pipeline, paced at 1M msgs/s: wire-decode -> first exec report back (round trip)\n");
    {
        const std::size_t paced_n = std::min<std::size_t>(cmds.size(), 1'000'000);
        std::vector<std::byte> paced_wire;
        for (std::size_t i = 0; i < paced_n; ++i) wire::encode(paced_wire, cmds[i]);
        auto r = run_pipeline<MatchingEngine<>>(paced_wire, paced_n, bc, 1000.0);
        const Pct p = percentiles(r.latency_ns);
        print_pct_header();
        print_pct_row("round_trip", r.latency_ns.size(), p);
        std::printf("  mean %.1f ns\n\n", p.mean);
    }

    // ------------------------------------------------------------------ 6. NSE exchange
    {
        const auto ncfg = bench::nse_bench_config(50);
        bench::NseWorkloadStats ns;
        const auto ncmds = bench::generate_nse_workload(n, seed + 1, ncfg, ns);
        std::printf("[6] NSE-style exchange: 50 instruments, all order types (%zu messages)\n", ncmds.size());
        std::printf("  mix: %zu limit (%zu with disclosed qty), %zu aggressive, %zu IOC, %zu market, %zu SL/SL-M, %zu cancel, %zu modify\n",
                    ns.limits, ns.iceberg, ns.aggressive, ns.ioc, ns.market, ns.stops, ns.cancels, ns.modifies);
        std::printf("  generated %zu trades, %zu stop triggers\n", ns.trades, ns.triggers);

        double best = 1e9;
        std::uint64_t nevents = 0;
        for (int r = 0; r < 3; ++r) {
            SinkListener s;
            nse::Exchange<SinkListener> ex(ncfg, s);
            const auto t0 = std::chrono::steady_clock::now();
            for (const Command& c : ncmds) ex.handle(c);
            const auto t1 = std::chrono::steady_clock::now();
            best = std::min(best, std::chrono::duration<double>(t1 - t0).count());
            nevents = s.events;
        }
        std::printf("  single thread : %7.2f M msgs/s   %6.1f ns/msg   (%llu exec reports)\n",
                    static_cast<double>(ncmds.size()) / best / 1e6, best * 1e9 / static_cast<double>(ncmds.size()),
                    static_cast<unsigned long long>(nevents));

        SinkListener s;
        nse::Exchange<SinkListener> ex(ncfg, s);
        std::vector<double> lat(ncmds.size());
        const std::uint64_t a0 = support::allocation_count();
        for (std::size_t i = 0; i < ncmds.size(); ++i) {
            const std::uint64_t t0 = ticks();
            ex.handle(ncmds[i]);
            lat[i] = static_cast<double>(ticks() - t0) * ns_per_tick;
        }
        const std::uint64_t a1 = support::allocation_count();
        print_pct_header();
        Pct pall = percentiles(lat);
        print_pct_row("ALL", ncmds.size(), pall);
        std::printf("  heap allocations during the run: %llu %s\n", static_cast<unsigned long long>(a1 - a0),
                    a1 == a0 ? "(zero-allocation verified)" : "(!!)");

        std::vector<std::byte> nwire;
        for (const Command& c : ncmds) wire::encode(nwire, c);
        auto r = run_pipeline<nse::ExchangeEngine<>>(nwire, ncmds.size(), ncfg, 0);
        std::printf("  threaded pipeline: %.2f M msgs/s, reports %llu vs %llu single-thread -> %s\n",
                    static_cast<double>(r.commands) / r.seconds / 1e6, static_cast<unsigned long long>(r.events),
                    static_cast<unsigned long long>(nevents), r.events == nevents ? "match" : "MISMATCH");
    }
    return 0;
}
