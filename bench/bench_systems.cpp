// Systems benchmarks: what durability and sharding cost.
//
//   ./meridian_bench_systems [messages=1000000]
//
//   1. Journal append + commit, per FsyncPolicy and batch size (group commit).
//   2. Threaded ExchangeEngine throughput: no journal vs journal (None) vs journal (Batch).
//   3. Snapshot size / write time, load time, journal replay rate (= recovery time).
//   4. ShardedExchange scaling from one router thread: 1, 2, 4 shards.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "meridian/engine.hpp"
#include "meridian/journal.hpp"
#include "meridian/nse/exchange.hpp"
#include "meridian/shard_router.hpp"
#include "meridian/snapshot.hpp"
#include "nse_workload.hpp"

using namespace meridian;
using namespace meridian::nse;
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

namespace {

double secs(Clock::time_point a, Clock::time_point b) { return std::chrono::duration<double>(b - a).count(); }

struct ScratchDir {
    fs::path p;
    explicit ScratchDir(const char* name) : p(fs::temp_directory_path() / name) {
        fs::remove_all(p);
        fs::create_directories(p);
    }
    ~ScratchDir() {
        std::error_code ec;
        fs::remove_all(p, ec);
    }
};

void bench_journal(const std::vector<Command>& cmds) {
    std::printf("\n== 1. Journal append + commit (72-byte records, mmap'd segments)\n");
    std::printf("   %-34s %12s %14s\n", "", "ns/record", "records/s");
    struct Case {
        const char* name;
        FsyncPolicy policy;
        std::size_t batch;
        std::size_t n;
    };
    const Case cases[] = {
        {"FsyncPolicy::None,  batch 256", FsyncPolicy::None, 256, cmds.size()},
        {"FsyncPolicy::Batch, batch 256", FsyncPolicy::Batch, 256, std::min<std::size_t>(cmds.size(), 200'000)},
        {"FsyncPolicy::Batch, batch 16", FsyncPolicy::Batch, 16, 20'000},
        {"FsyncPolicy::Batch, batch 1", FsyncPolicy::Batch, 1, 2'000},
    };
    for (const Case& c : cases) {
        ScratchDir d("meridian-bench-wal");
        Journal j({d.p, std::size_t{1} << 20, c.policy});
        j.append(cmds[0]);  // creates + pre-faults the segment outside the timed loop
        j.commit();
        const auto t0 = Clock::now();
        for (std::size_t i = 0; i < c.n; ++i) {
            j.append(cmds[i % cmds.size()]);
            if ((i + 1) % c.batch == 0) j.commit();
        }
        j.commit();
        const double s = secs(t0, Clock::now());
        std::printf("   %-34s %12.1f %14.0f\n", c.name, s * 1e9 / static_cast<double>(c.n), static_cast<double>(c.n) / s);
    }
    std::printf("   (batch = commands per msync; the engine commits once per drained ring batch)\n");
}

template <class Eng>
double drive(Eng& e, const std::vector<Command>& cmds) {
    std::thread t([&] { e.run(-1); });
    std::size_t reports = 0;
    auto drain = [&] { return e.outbound().drain([&](const ExecReport&) { ++reports; }, 4096); };
    const auto t0 = Clock::now();
    for (const Command& c : cmds)
        while (!e.inbound().try_push(c)) drain();
    while (!e.inbound().try_push(Eng::control(Command::Type::Stop))) drain();
    while (!e.finished()) drain();
    const double s = secs(t0, Clock::now());
    t.join();
    while (drain() > 0) {
    }
    return s;
}

void bench_engine(const ExchangeConfig& cfg, const std::vector<Command>& cmds) {
    using Eng = ExchangeEngine<1u << 16, 1u << 17>;
    std::printf("\n== 2. Threaded engine throughput, %zu NSE messages (producer thread + matching thread)\n", cmds.size());
    struct Case {
        const char* name;
        bool durable;
        FsyncPolicy policy;
    };
    for (const Case c : {Case{"no journal", false, FsyncPolicy::None}, Case{"journal, FsyncPolicy::None", true, FsyncPolicy::None},
                         Case{"journal, FsyncPolicy::Batch", true, FsyncPolicy::Batch}}) {
        ScratchDir d("meridian-bench-engine");
        auto e = std::make_unique<Eng>(cfg);
        if (c.durable) e->enable_durability({d.p, c.policy, std::size_t{1} << 21, 2});
        const double s = drive(*e, cmds);
        std::printf("   %-30s %8.2f M msgs/s", c.name, static_cast<double>(cmds.size()) / s / 1e6);
        if (c.durable) std::printf("   (%llu group commits, avg %.0f cmds each)",
                                   static_cast<unsigned long long>(e->journal()->commits()),
                                   static_cast<double>(cmds.size()) / static_cast<double>(std::max<std::uint64_t>(1, e->journal()->commits())));
        std::printf("\n");
    }
}

void bench_recovery(const ExchangeConfig& cfg, const std::vector<Command>& cmds) {
    std::printf("\n== 3. Snapshot and recovery\n");
    struct Null {
        void on_event(const ExecReport&) {}
    } null;
    Exchange<Null> ex(cfg, null);
    for (const Command& c : cmds) ex.handle(c);
    std::size_t open = 0;
    for (std::uint32_t i = 0; i < ex.instrument_count(); ++i) open += ex.open_orders(i);

    ScratchDir d("meridian-bench-snap");
    ByteWriter w;
    auto t0 = Clock::now();
    begin_snapshot(w);
    ex.save(w);
    finish_snapshot(w, cmds.size(), ex.snapshot_fingerprint());
    const double t_ser = secs(t0, Clock::now());
    t0 = Clock::now();
    write_snapshot(d.p, cmds.size(), w);
    const double t_write = secs(t0, Clock::now());
    Exchange<Null> back(cfg, null);  // constructing (pre-faulting the pools) is startup cost, not load
    t0 = Clock::now();
    auto img = read_snapshot(snapshot_path(d.p, cmds.size()), ex.snapshot_fingerprint());
    const double t_read = secs(t0, Clock::now());
    t0 = Clock::now();
    ByteReader r = img->payload();
    const bool ok = back.load(r) && r.at_end();
    const double t_load = secs(t0, Clock::now());
    std::printf("   image of %zu open orders: %.2f MB\n", open, static_cast<double>(w.size()) / 1e6);
    std::printf("   serialise %.2f ms (the matching-thread pause) | write+fsync+rename %.2f ms | read+verify %.2f ms | load %.2f ms%s\n",
                t_ser * 1e3, t_write * 1e3, t_read * 1e3, t_load * 1e3, ok ? "" : "  LOAD FAILED");

    // Replay = journal read + re-matching, i.e. recovery time without a snapshot.
    {
        Journal j({d.p / "wal", std::size_t{1} << 21});
        for (const Command& c : cmds) j.append(c);
    }
    Journal j({d.p / "wal", std::size_t{1} << 21});
    Exchange<Null> replayed(cfg, null);
    t0 = Clock::now();
    const auto n = j.replay(0, [&](std::uint64_t, const Command& c) { replayed.handle(c); });
    const double t_replay = secs(t0, Clock::now());
    std::printf("   journal replay: %llu records in %.1f ms = %.2f M records/s  -> recovery time ~ snapshot load + suffix / rate\n",
                static_cast<unsigned long long>(n), t_replay * 1e3, static_cast<double>(n) / t_replay / 1e6);
}

void bench_shards(std::size_t n) {
    std::printf("\n== 4. Sharding: one router thread fanning out to N matching threads (%u hardware threads)\n",
                std::thread::hardware_concurrency());
    const ExchangeConfig cfg = bench::nse_bench_config(32);
    bench::NseWorkloadStats st;
    const auto cmds = bench::generate_nse_workload(n, 99, cfg, st);
    for (std::uint32_t shards : {1u, 2u, 4u, 8u}) {
        if (shards > 1 && shards + 1 > std::thread::hardware_concurrency()) {
            std::printf("   %u shard(s): skipped (needs %u cores)\n", shards, shards + 1);
            continue;
        }
        ShardedExchange<1u << 16, 1u << 17> sx(cfg, shards);
        std::size_t reports = 0;
        auto sink = [&](const ExecReport&) { ++reports; };
        sx.start();
        const auto t0 = Clock::now();
        for (const Command& c : cmds)
            while (sx.route(c) != RouteStatus::Ok) sx.poll(sink);
        sx.stop(sink);
        const double s = secs(t0, Clock::now());
        std::printf("   %u shard(s): %8.2f M msgs/s  (%zu reports)\n", shards, static_cast<double>(cmds.size()) / s / 1e6, reports);
    }
    std::printf("   (the router thread also drains every report; past a few shards it, not matching, is the limit)\n");
}

}  // namespace

int main(int argc, char** argv) {
    const std::size_t n = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 1'000'000;
    const ExchangeConfig cfg = bench::nse_bench_config(50);
    bench::NseWorkloadStats st;
    const auto cmds = bench::generate_nse_workload(n, 42, cfg, st);
    std::printf("Meridian systems benchmark: %zu messages, 50 instruments\n", cmds.size());
    bench_journal(cmds);
    bench_engine(cfg, cmds);
    bench_recovery(cfg, cmds);
    bench_shards(n);
    return 0;
}
