#pragma once
// Matching-engine runtime: a pinned, single-writer matching thread fed by an
// inbound SPSC ring and publishing execution reports to an outbound SPSC ring.
// The same runtime drives a single OrderBook (MatchingEngine) or the full
// multi-instrument NSE exchange (nse::ExchangeEngine).
//
//   gateway thread ──Command──▶ [SPSC in] ──▶ matching thread (pinned core)
//                                                │ OrderBook (single writer, no locks)
//   gateway/publisher ◀──ExecReport── [SPSC out] ◀┘
//
// The matching thread busy-polls (no condition variables, no futex syscalls,
// no sleeps) and processes messages in batches.
//
// Durability (optional, enable_durability() before run()):
//
//   drain batch ──▶ journal.append() × n ──▶ journal.commit() ──▶ match × n ──▶ publish reports
//                   (memcpy into mmap)       (one msync per batch      (no report leaves the engine
//                                             under FsyncPolicy::Batch) before its command is durable)
//
// A Snapshot control command makes the matching thread write a state image at that
// exact point in the command stream; older journal segments are then retired.
// Recovery = newest valid snapshot + replay of the journal after it, with output muted.

#include <algorithm>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <memory>
#include <optional>
#include <utility>

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

#include "meridian/events.hpp"
#include "meridian/journal.hpp"
#include "meridian/order_book.hpp"
#include "meridian/protocol.hpp"
#include "meridian/snapshot.hpp"
#include "meridian/spsc_ring.hpp"

namespace meridian {

// Pin the calling thread to one CPU core. Returns false if unsupported/denied.
inline bool pin_current_thread(int cpu) noexcept {
#ifdef __linux__
    if (cpu < 0) return false;
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(static_cast<unsigned>(cpu), &set);
    return pthread_setaffinity_np(pthread_self(), sizeof(set), &set) == 0;
#else
    (void)cpu;
    return false;
#endif
}

// Spin-wait hint: tells the core we are in a busy loop (saves power, frees
// pipeline resources for the sibling hyperthread, avoids memory-order nukes).
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#endif
}

// Monotonic nanoseconds. On Linux clock_gettime(CLOCK_MONOTONIC) is served by
// the vDSO -- it does not enter the kernel.
inline std::uint64_t now_ns() noexcept {
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<std::uint64_t>(ts.tv_sec) * 1'000'000'000ull + static_cast<std::uint64_t>(ts.tv_nsec);
}

// Adapter that lets a single OrderBook be driven by Commands.
template <class Listener>  // unconstrained: used as a template template argument
class BookCore {
public:
    BookCore(const BookConfig& cfg, Listener& l) : book_(cfg, l) {}
    void handle(const Command& c) {
        switch (c.type) {
            case Command::Type::Add:    book_.add(c.id, c.side, c.ord_type, c.price, c.qty, c.trader); break;
            case Command::Type::Cancel: book_.cancel(c.id); break;
            case Command::Type::Modify: book_.modify(c.id, c.price, c.qty); break;
            default: break;
        }
    }
    const OrderBook<Listener>& book() const noexcept { return book_; }

private:
    OrderBook<Listener> book_;
};

// A core that can write and load a state image (nse::Exchange can; the single-book
// BookCore cannot, so a durable MatchingEngine recovers by full journal replay).
template <class Core>
concept Snapshottable = requires(Core& c, const Core& cc, ByteWriter& w, ByteReader& r) {
    { cc.snapshot_fingerprint() } -> std::convertible_to<std::uint64_t>;
    cc.save(w);
    { c.load(r) } -> std::convertible_to<bool>;
};

struct DurabilityOptions {
    std::filesystem::path dir;                           // journal segments + snapshots
    FsyncPolicy fsync = FsyncPolicy::None;
    std::size_t segment_records = std::size_t{1} << 20;  // records per journal segment
    std::size_t keep_snapshots = 2;                      // the journal is kept back to the oldest kept image
};

struct RecoveryReport {
    bool snapshot_loaded = false;
    std::uint64_t snapshot_seq = 0;      // last journal seq the loaded image covers (0 = none)
    std::size_t snapshots_rejected = 0;  // newer images skipped (corrupt, truncated or another config)
    std::uint64_t replayed = 0;          // journal records re-applied after the image
    std::uint64_t next_seq = 1;          // sequence number the next command will get
    JournalScan journal;                 // what the journal scan found (torn tail, discarded segments)
    std::uint64_t elapsed_ns = 0;
};

// Pinned single-writer runtime around any "core" (an OrderBook adapter, or the whole
// multi-instrument nse::Exchange). CoreT<L> must be constructible from (Config, L&)
// and expose handle(const Command&).
template <template <class> class CoreT, class Config, std::size_t InCapacity = (1u << 16),
          std::size_t OutCapacity = (1u << 17)>
class EngineRunner {
public:
    using InRing  = SpscRing<Command, InCapacity>;
    using OutRing = SpscRing<ExecReport, OutCapacity>;

    struct RingPublisher {
        OutRing* ring;
        std::uint64_t ts = 0;
        bool muted = false;  // true while replaying the journal: those reports were already published
        void on_event(const ExecReport& r) noexcept {
            if (muted) [[unlikely]] return;
            ExecReport e = r;
            e.ts = ts;
            // Back-pressure: if the consumer falls behind we spin rather than drop.
            while (!ring->try_push(e)) cpu_relax();
        }
    };
    using Core = CoreT<RingPublisher>;

    explicit EngineRunner(const Config& cfg) : cfg_(cfg), publisher_{&out_} { core_.emplace(cfg_, publisher_); }

    EngineRunner(const EngineRunner&) = delete;
    EngineRunner& operator=(const EngineRunner&) = delete;

    InRing&  inbound() noexcept { return in_; }
    OutRing& outbound() noexcept { return out_; }

    // Recover from `opt.dir` (newest valid snapshot + journal replay) and journal every
    // state-changing command from now on. Call once, before run() and before any command.
    // Replayed commands produce no output: their reports were published before the crash.
    // Throws if the journal has a gap that no snapshot covers.
    RecoveryReport enable_durability(const DurabilityOptions& opt) {
        const std::uint64_t t0 = now_ns();
        RecoveryReport rep;
        dur_ = opt;
        std::filesystem::create_directories(opt.dir);
        struct Mute {
            RingPublisher& p;
            explicit Mute(RingPublisher& x) : p(x) { p.muted = true; }
            ~Mute() { p.muted = false; }
        } mute(publisher_);

        if constexpr (Snapshottable<Core>) {
            for (const auto& [seq, path] : list_snapshots(opt.dir)) {
                if (auto img = read_snapshot(path, core_->snapshot_fingerprint())) {
                    ByteReader r = img->payload();
                    if (core_->load(r) && r.at_end()) {
                        rep.snapshot_loaded = true;
                        rep.snapshot_seq = img->seq;
                        break;
                    }
                    core_.emplace(cfg_, publisher_);  // discard the half-loaded state
                }
                ++rep.snapshots_rejected;
            }
        }
        journal_ = std::make_unique<Journal>(JournalOptions{opt.dir, opt.segment_records, opt.fsync},
                                             rep.snapshot_seq + 1);
        rep.journal = journal_->scan();
        rep.replayed = journal_->replay(rep.snapshot_seq, [&](std::uint64_t, const Command& c) {
            publisher_.ts = c.ts;
            core_->handle(c);
        });
        journal_->prepare();  // create + pre-fault the segment now, not on the first order
        rep.next_seq = journal_->next_seq();
        applied_seq_ = rep.next_seq - 1;
        rep.elapsed_ns = now_ns() - t0;
        return rep;
    }

    // Run the matching loop on the calling thread until a Stop command arrives.
    void run(int cpu = -1) {
        pinned_.store(pin_current_thread(cpu), std::memory_order_relaxed);
        if (journal_) run_durable();
        else run_volatile();
        finished_.store(true, std::memory_order_release);
    }

    [[nodiscard]] bool finished() const noexcept { return finished_.load(std::memory_order_acquire); }
    [[nodiscard]] bool pinned() const noexcept { return pinned_.load(std::memory_order_relaxed); }
    [[nodiscard]] bool durable() const noexcept { return journal_ != nullptr; }
    // Read after finished() (or from the matching thread).
    [[nodiscard]] std::uint64_t processed() const noexcept { return processed_; }
    [[nodiscard]] std::uint64_t snapshots_taken() const noexcept { return snapshots_taken_; }
    [[nodiscard]] std::uint64_t snapshot_failures() const noexcept { return snapshot_failures_; }
    [[nodiscard]] std::uint64_t last_snapshot_ns() const noexcept { return last_snapshot_ns_; }
    [[nodiscard]] std::size_t last_snapshot_bytes() const noexcept { return last_snapshot_bytes_; }
    [[nodiscard]] const Journal* journal() const noexcept { return journal_.get(); }
    // Only touch from the matching thread, or after finished().
    [[nodiscard]] Core& core_unsafe() noexcept { return *core_; }

    static Command control(Command::Type t) noexcept {
        Command c{};
        c.type = t;
        return c;
    }

private:
    static constexpr std::size_t kBatch = 256;

    // Returns false on Stop. Stop and Snapshot are the two highest enumerators, so
    // the hot path pays a single compare for both.
    bool dispatch(const Command& c) {
        if (c.type >= Command::Type::Stop) [[unlikely]] {
            if (c.type == Command::Type::Stop) return false;
            take_snapshot();
            return true;
        }
        publisher_.ts = c.ts;
        ++processed_;
        ++applied_seq_;  // every non-control command is journaled, in order, with dense seqs
        core_->handle(c);
        return true;
    }

    void run_volatile() {
        bool running = true;
        while (running) {
            const std::size_t n = in_.drain([&](const Command& c) { running = dispatch(c) && running; }, kBatch);
            if (n == 0) cpu_relax();
        }
    }

    // Write-ahead: the whole batch is journaled and committed before any of it is
    // matched, so no report can leave the engine for a command that is not durable.
    void run_durable() {
        Command batch[kBatch];
        bool running = true;
        while (running) {
            std::size_t n = 0;
            in_.drain([&](const Command& c) { batch[n++] = c; }, kBatch);
            if (n == 0) {
                cpu_relax();
                continue;
            }
            for (std::size_t i = 0; i < n; ++i)
                if (is_journaled(batch[i].type)) journal_->append(batch[i]);
            journal_->commit();  // group commit: one flush per batch
            for (std::size_t i = 0; i < n; ++i) running = dispatch(batch[i]) && running;
        }
        journal_->commit();
    }

    // Runs on the matching thread between two commands: a consistent cut for free.
    // The image is labelled with the last *applied* seq, not journal.last_seq(): group
    // commit has already journaled the rest of the batch, which the image does not contain.
    void take_snapshot() {
        if constexpr (Snapshottable<Core>) {
            if (!journal_) return;
            const std::uint64_t t0 = now_ns();
            try {
                const std::uint64_t seq = applied_seq_;
                begin_snapshot(snap_buf_);
                core_->save(snap_buf_);
                finish_snapshot(snap_buf_, seq, core_->snapshot_fingerprint());
                write_snapshot(dur_.dir, seq, snap_buf_);
                const std::uint64_t oldest_kept = prune_snapshots(dur_.dir, std::max<std::size_t>(1, dur_.keep_snapshots));
                if (oldest_kept > 0) journal_->retire_through(oldest_kept);
                ++snapshots_taken_;
                last_snapshot_bytes_ = snap_buf_.size();
            } catch (...) {
                ++snapshot_failures_;  // the journal still has everything; recovery just replays more
            }
            last_snapshot_ns_ = now_ns() - t0;
        }
    }

    Config cfg_;
    InRing in_;
    OutRing out_;
    RingPublisher publisher_;
    std::optional<Core> core_;
    std::uint64_t processed_ = 0;
    std::atomic<bool> finished_{false};
    std::atomic<bool> pinned_{false};

    DurabilityOptions dur_;
    std::unique_ptr<Journal> journal_;
    std::uint64_t applied_seq_ = 0;  // seq of the last journaled command applied to the core
    ByteWriter snap_buf_;
    std::uint64_t snapshots_taken_ = 0;
    std::uint64_t snapshot_failures_ = 0;
    std::uint64_t last_snapshot_ns_ = 0;
    std::size_t last_snapshot_bytes_ = 0;
};

template <std::size_t InCapacity = (1u << 16), std::size_t OutCapacity = (1u << 17)>
using MatchingEngine = EngineRunner<BookCore, BookConfig, InCapacity, OutCapacity>;

}  // namespace meridian
