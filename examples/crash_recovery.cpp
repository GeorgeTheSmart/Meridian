// Crash-recovery walkthrough.
//
//   1. A child process runs a durable ExchangeEngine, trades, snapshots, and is then
//      killed with _Exit(): no destructors, no flush, no clean shutdown -- like kill -9.
//   2. A torn half-written record is planted after the last good one (what a power cut
//      mid-append can leave behind).
//   3. The parent recovers a fresh engine from disk: newest valid snapshot + journal replay.
//   4. It keeps trading and proves the recovered exchange is indistinguishable from one
//      that never crashed: identical execution reports and identical market data.
//
//   ./meridian_recovery_demo [--fsync] [dir]
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "../bench/nse_workload.hpp"
#include "meridian/engine.hpp"
#include "meridian/journal.hpp"
#include "meridian/nse/exchange.hpp"

using namespace meridian;
using namespace meridian::nse;
namespace fs = std::filesystem;

namespace {

constexpr std::size_t kCommands = 240'000;
constexpr std::size_t kCrashAt = 180'000;
constexpr std::size_t kSnapshotEvery = 50'000;
constexpr std::size_t kSegment = 1u << 16;
using Engine = ExchangeEngine<1u << 14, 1u << 16>;

ExchangeConfig config() {
    ExchangeConfig cfg;
    const struct { const char* sym; Paise close; } syms[] = {
        {"RELIANCE", 1400'00}, {"TCS", 3480'00}, {"INFY", 1520'00}, {"HDFCBANK", 1980'00},
        {"ITC", 410'00},       {"SBIN", 815'00}, {"TATASTEEL", 152'40}, {"WIPRO", 248'60},
    };
    for (const auto& s : syms) {
        InstrumentSpec spec;
        spec.symbol = s.sym;
        spec.prev_close = s.close;
        spec.band_pct = 20;
        cfg.instruments.push_back(spec);
    }
    cfg.max_orders = 1u << 18;
    cfg.max_stop_orders = 1u << 15;
    cfg.max_auction_orders = 1u << 10;
    return cfg;
}

std::vector<Command> workload(const ExchangeConfig& cfg) {
    bench::NseWorkloadStats st;
    return bench::generate_nse_workload(kCommands, 2026, cfg, st);
}

// Push cmds[from, to) into a running engine, collecting reports.
template <class F>
void feed(Engine& e, const std::vector<Command>& cmds, std::size_t from, std::size_t to, std::size_t snap_every, F&& sink) {
    auto drain = [&] { return e.outbound().drain(sink, 4096); };
    auto push = [&](const Command& c) {
        while (!e.inbound().try_push(c)) drain();
    };
    for (std::size_t i = from; i < to; ++i) {
        push(cmds[i]);
        if (snap_every && (i + 1) % snap_every == 0) push(Engine::control(Command::Type::Snapshot));
    }
}

double ms(std::uint64_t ns) { return static_cast<double>(ns) / 1e6; }

int child(const fs::path& dir, bool fsync) {
    const ExchangeConfig cfg = config();
    const auto cmds = workload(cfg);
    auto e = std::make_unique<Engine>(cfg);
    e->enable_durability({dir, fsync ? FsyncPolicy::Batch : FsyncPolicy::None, kSegment, 2});
    std::thread t([&] { e->run(-1); });
    t.detach();  // never joined: this process is about to die
    feed(*e, cmds, 0, kCrashAt, kSnapshotEvery, [](const ExecReport&) {});
    while (e->inbound().size_approx() > 0) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));  // let the last batch be journaled
    std::printf("   child : %zu commands sent, %zu snapshots requested -- now _Exit(9) without any cleanup\n",
                kCrashAt, kCrashAt / kSnapshotEvery);
    std::fflush(stdout);
    std::_Exit(9);
}

}  // namespace

int main(int argc, char** argv) {
    bool fsync = false;
    bool is_child = false;
    fs::path dir = fs::temp_directory_path() / "meridian-recovery-demo";
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--fsync") == 0) fsync = true;
        else if (std::strcmp(argv[i], "--child") == 0) is_child = true;
        else dir = argv[i];
    }
    if (is_child) return child(dir, fsync);

    std::printf("══ 1. Start a durable exchange in a child process and kill it mid-session\n");
    std::printf("   journal + snapshots in %s  (FsyncPolicy::%s)\n", dir.string().c_str(), fsync ? "Batch" : "None");
    fs::remove_all(dir);
    fs::create_directories(dir);
    std::string cmd = "\"" + std::string(argv[0]) + "\" --child " + (fsync ? "--fsync " : "") + "\"" + dir.string() + "\"";
#ifdef _WIN32
    cmd = "\"" + cmd + "\"";  // cmd.exe strips one outer pair of quotes
#endif
    std::fflush(stdout);
    const int rc = std::system(cmd.c_str());
    std::printf("   child exited with status %d (crashed, as intended)\n\n", rc);

    // What did it leave behind?
    std::uint64_t last = 0;
    {
        const auto snaps = list_snapshots(dir);
        std::printf("══ 2. On disk: snapshots at seq");
        for (const auto& s : snaps) std::printf(" %llu", static_cast<unsigned long long>(s.first));
        // Older segments were retired once covered by the older kept snapshot, so the journal
        // is opened the way recovery opens it: from the newest snapshot onward.
        Journal j({dir, kSegment}, snaps.empty() ? 1 : snaps.front().first + 1);
        last = j.last_seq();
        std::printf("; journal segments hold records %llu..%llu\n", static_cast<unsigned long long>(j.first_seq()),
                    static_cast<unsigned long long>(last));
    }
    {
        // Simulate a power cut mid-append: the slot after the last record holds half a record.
        const std::uint64_t seq = last + 1, base = (seq - 1) / kSegment * kSegment + 1;
        const fs::path seg = dir / Journal::segment_name(base);
        if (fs::exists(seg)) {
            auto m = io::MappedFile::open(seg, static_cast<std::size_t>(fs::file_size(seg)));
            JournalRecord torn{};
            torn.seq = seq;
            torn.size = sizeof(Command);
            torn.cmd.type = Command::Type::Add;
            torn.cmd.id = 0xBAD;
            std::memcpy(m.data() + 64 + (seq - base) * sizeof torn, &torn, sizeof torn);  // crc never written
            std::printf("   planted a torn record at seq %llu (as a power cut mid-append would)\n\n",
                        static_cast<unsigned long long>(seq));
        }
    }

    std::printf("══ 3. Restart: recover from disk\n");
    const ExchangeConfig cfg = config();
    const auto cmds = workload(cfg);
    auto e = std::make_unique<Engine>(cfg);
    const RecoveryReport rep = e->enable_durability({dir, fsync ? FsyncPolicy::Batch : FsyncPolicy::None, kSegment, 2});
    std::printf("   snapshot   : %s seq %llu%s\n", rep.snapshot_loaded ? "loaded at" : "none,",
                static_cast<unsigned long long>(rep.snapshot_seq),
                rep.snapshots_rejected ? " (newer image rejected)" : "");
    std::printf("   journal    : replayed %llu records after it; torn tail %s\n",
                static_cast<unsigned long long>(rep.replayed), rep.journal.torn_tail ? "detected and wiped" : "none");
    std::printf("   recovered  : through seq %llu in %.1f ms; resuming at command #%llu\n\n",
                static_cast<unsigned long long>(rep.next_seq - 1), ms(rep.elapsed_ns),
                static_cast<unsigned long long>(rep.next_seq));

    // Every command is journaled with seq = index + 1, so the recovered engine resumes at
    // cmds[next_seq - 1]. The reference exchange gets the same prefix, then both continue.
    const std::size_t resume = static_cast<std::size_t>(rep.next_seq - 1);
    std::printf("══ 4. Keep trading (%zu more commands) and compare with an exchange that never crashed\n",
                cmds.size() - resume);
    std::vector<ExecReport> got;
    std::thread t([&] { e->run(-1); });
    feed(*e, cmds, resume, cmds.size(), 0, [&](const ExecReport& r) { got.push_back(r); });
    while (!e->inbound().try_push(Engine::control(Command::Type::Stop))) e->outbound().drain([&](const ExecReport& r) { got.push_back(r); }, 4096);
    while (!e->finished()) e->outbound().drain([&](const ExecReport& r) { got.push_back(r); }, 4096);
    t.join();
    while (e->outbound().drain([&](const ExecReport& r) { got.push_back(r); }, 4096) > 0) {
    }

    struct Rec {
        std::vector<ExecReport> ev;
        void on_event(const ExecReport& r) { ev.push_back(r); }
    } ref;
    Exchange<Rec> never_crashed(cfg, ref);
    for (std::size_t i = 0; i < resume; ++i) never_crashed.handle(cmds[i]);
    ref.ev.clear();
    for (std::size_t i = resume; i < cmds.size(); ++i) never_crashed.handle(cmds[i]);

    const bool same_events = got == ref.ev;
    std::printf("   execution reports : %zu vs %zu  %s\n", got.size(), ref.ev.size(), same_events ? "identical" : "DIFFERENT");
    bool same_quotes = true;
    auto& rec = e->core_unsafe();
    auto same_depth = [](const std::array<DepthRow, 5>& x, const std::array<DepthRow, 5>& y) {
        for (std::size_t k = 0; k < x.size(); ++k)
            if (x[k].price != y[k].price || x[k].qty != y[k].qty || x[k].orders != y[k].orders) return false;
        return true;
    };
    for (std::uint32_t i = 0; i < cfg.instruments.size(); ++i) {
        const Quote a = rec.quote(i), b = never_crashed.quote(i);
        const bool same = a.ltp == b.ltp && a.volume == b.volume && a.trades == b.trades && same_depth(a.bids, b.bids) &&
                          same_depth(a.asks, b.asks) && a.total_buy_qty == b.total_buy_qty &&
                          a.total_sell_qty == b.total_sell_qty;
        same_quotes = same_quotes && same;
        std::printf("   %-10s LTP %9s  volume %9llu  trades %7llu  best bid %9s  %s\n", cfg.instruments[i].symbol.c_str(),
                    format_rupees(a.ltp).c_str(), static_cast<unsigned long long>(a.volume),
                    static_cast<unsigned long long>(a.trades), a.bid_levels ? format_rupees(a.bids[0].price).c_str() : "-",
                    same ? "= never-crashed" : "MISMATCH");
    }
    std::printf("\n%s\n", same_events && same_quotes ? "Recovered exchange is identical to the one that never crashed."
                                                     : "MISMATCH after recovery");
    fs::remove_all(dir);
    return same_events && same_quotes ? 0 : 1;
}
