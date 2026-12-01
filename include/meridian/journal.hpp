#pragma once
// Write-ahead log (command journal) for the matching engine.
//
// The engine is a deterministic state machine: the same sequence of Commands always
// produces the same books and the same ExecReports (integer prices, no wall clock,
// single writer). So the *inputs* are the only thing that must be made durable.
// Rebuilding the state = load the latest snapshot + replay the journal after it.
//
// On disk: a directory of fixed-size, preallocated segment files, each mmap'd:
//
//   wal-<base seq, 20 digits>.log
//   ┌──────────── 64 B header ────────────┬─────── 72 B ───────┬─────── 72 B ───────┬── ... zeros
//   │ "APXWAL01" ver rec_size base cap    │ seq crc size Cmd   │ seq crc size Cmd   │
//   └─────────────────────────────────────┴────────────────────┴────────────────────┴──
//
//  * Record i of a segment has seq = base + i: sequence numbers are dense and
//    position-addressed, so a record can be found without an index.
//  * crc = CRC-32C over the record (minus the crc field). A process killed mid-append,
//    or a power cut that persisted some pages but not others, leaves a record whose
//    crc (or seq) does not match: that is the end of the log.
//  * Recovery wipes everything after the last valid record. Without this, a stale
//    record that happened to be persisted *after* a torn one could be resurrected once
//    new appends refilled the gap.
//  * append() is a 72-byte memcpy into the mapping: no syscall. commit() makes the
//    batch durable according to the FsyncPolicy (one msync per batch = group commit).
//  * Segments are preallocated and pre-faulted when created, so an append never
//    allocates disk blocks or takes a page fault. Creating the next segment does, on
//    the matching thread: size segments so that this happens rarely (1M records =
//    72 MiB by default), or pre-create the next segment from a helper thread.
//  * Once a snapshot covers a segment, retire_through() deletes it.
//
// Byte order and struct layout are the host's (the same binary writes and reads it).
// Single-threaded: only the matching thread touches a Journal.

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>

#include "meridian/crc32c.hpp"
#include "meridian/io/mapped_file.hpp"
#include "meridian/protocol.hpp"

namespace meridian {

enum class FsyncPolicy : std::uint8_t {
    // Appends live in the OS page cache. They survive a crash of the *process*
    // (kill -9, segfault, OOM kill), not of the *machine* (power loss, kernel panic).
    None,
    // Group commit: commit() calls msync(MS_SYNC) once per drained batch, before any
    // result of that batch is published. Survives power loss; costs one device flush
    // per batch (tens of µs on an NVMe drive with power-loss protection, ms on others).
    Batch,
};

struct JournalOptions {
    std::filesystem::path dir;
    std::size_t segment_records = std::size_t{1} << 20;  // 72 MiB per segment
    FsyncPolicy fsync = FsyncPolicy::None;
};

struct JournalRecord {
    std::uint64_t seq;
    std::uint32_t crc;   // CRC-32C over seq, size and cmd
    std::uint32_t size;  // sizeof(Command): guards against reading a log from an incompatible build
    Command cmd;
};
static_assert(sizeof(JournalRecord) == 72);
static_assert(std::is_trivially_copyable_v<JournalRecord>);

// What opening the journal found on disk.
struct JournalScan {
    std::uint64_t first_seq = 0;         // oldest record on disk (0 = none)
    std::uint64_t last_seq = 0;          // newest valid record (0 = none)
    std::size_t segments = 0;
    bool torn_tail = false;              // garbage after the last valid record was found and wiped
    std::size_t discarded_segments = 0;  // segments after a break in the log (renamed *.discarded)
    std::size_t dropped_segments = 0;    // segments wholly before the snapshot point (deleted)
};

class Journal {
    struct Header {
        char magic[8];
        std::uint32_t version;
        std::uint32_t record_size;
        std::uint64_t base_seq;
        std::uint64_t capacity;
        std::uint8_t reserved[32];
    };
    static_assert(sizeof(Header) == 64);

    struct Segment {
        std::filesystem::path path;
        std::uint64_t base = 0;
        std::uint64_t count = 0;
        std::uint64_t capacity = 0;
        [[nodiscard]] std::uint64_t last() const noexcept { return base + count - 1; }  // valid if count > 0
    };

    static constexpr char kMagic[8] = {'A', 'P', 'X', 'W', 'A', 'L', '0', '1'};
    static constexpr std::uint32_t kVersion = 1;
    static constexpr std::size_t kHeaderSize = sizeof(Header);
    static constexpr std::size_t kRec = sizeof(JournalRecord);
    static constexpr std::size_t kNone = ~std::size_t{0};

public:
    // Opens (creating the directory if needed) and validates the existing log, wiping a
    // torn tail. Does not replay: call replay() before the first append().
    // `min_next_seq` is one past the sequence number covered by the snapshot being
    // recovered from (1 = no snapshot). Segments wholly covered by it are dropped;
    // a journal that starts *after* it means records are missing, and throws.
    explicit Journal(JournalOptions opt, std::uint64_t min_next_seq = 1) : opt_(std::move(opt)) {
        if (opt_.segment_records == 0) throw std::invalid_argument("Journal: segment_records == 0");
        std::filesystem::create_directories(opt_.dir);
        open_existing();
        const std::uint64_t first = segments_.empty() ? 0 : segments_.front().base;
        if (first != 0 && first > min_next_seq)
            throw std::runtime_error("Journal: gap -- recovery needs seq " + std::to_string(min_next_seq) +
                                     " but the journal starts at " + std::to_string(first));
        if (next_seq_ < min_next_seq) {
            // The snapshot is ahead of everything on disk: those records are redundant, and
            // the next segment must start at min_next_seq to keep sequence numbers dense.
            active_.close();
            for (const Segment& s : segments_) {
                std::error_code ec;
                std::filesystem::remove(s.path, ec);
                ++scan_.dropped_segments;
            }
            segments_.clear();
            next_seq_ = min_next_seq;
            last_seq_ = min_next_seq - 1;
        }
        scan_.segments = segments_.size();
        scan_.first_seq = first_seq();
        scan_.last_seq = segments_.empty() ? 0 : last_seq_;
    }

    ~Journal() {
        try {
            commit();
        } catch (...) {
        }
    }

    Journal(const Journal&) = delete;
    Journal& operator=(const Journal&) = delete;

    // f(std::uint64_t seq, const Command&) for every record with seq > after_seq, in order.
    template <class F>
    std::uint64_t replay(std::uint64_t after_seq, F&& f) {
        std::uint64_t n = 0;
        for (std::size_t k = 0; k < segments_.size(); ++k) {
            const Segment& s = segments_[k];
            if (s.count == 0 || s.last() <= after_seq) continue;
            io::MappedFile tmp;
            const std::byte* base = nullptr;
            if (k + 1 == segments_.size() && active_.is_open()) {
                base = active_.data();
            } else {
                tmp = io::MappedFile::open(s.path, kHeaderSize + s.capacity * kRec);
                base = tmp.data();
            }
            const std::uint64_t from = after_seq >= s.base ? after_seq - s.base + 1 : 0;
            for (std::uint64_t i = from; i < s.count; ++i) {
                JournalRecord r;
                std::memcpy(&r, base + kHeaderSize + i * kRec, kRec);
                f(r.seq, static_cast<const Command&>(r.cmd));
                ++n;
            }
        }
        return n;
    }

    // Make sure a writable segment exists, so the first append() does not pay for creating
    // and pre-faulting one. Called at startup, off the trading path.
    void prepare() {
        if (!active_.is_open() || active_idx_ == active_cap_) roll();
    }

    // Append one command; returns its sequence number. Not durable until commit().
    std::uint64_t append(const Command& c) {
        if (!active_.is_open() || active_idx_ == active_cap_) [[unlikely]] roll();
        JournalRecord r;
        std::memset(static_cast<void*>(&r), 0, sizeof r);  // padding is covered by the crc: make it determinate
        r.seq = next_seq_;
        r.size = static_cast<std::uint32_t>(sizeof(Command));
        std::memcpy(&r.cmd, &c, sizeof c);
        r.crc = record_crc(reinterpret_cast<const std::byte*>(&r));
        const std::size_t off = kHeaderSize + active_idx_ * kRec;
        std::memcpy(active_.data() + off, &r, kRec);
        if (dirty_begin_ == kNone) dirty_begin_ = off;
        dirty_end_ = off + kRec;
        ++active_idx_;
        ++segments_.back().count;
        last_seq_ = next_seq_++;
        return last_seq_;
    }

    // Make everything appended so far durable under the configured policy.
    void commit() {
        if (dirty_begin_ == kNone) return;
        if (opt_.fsync == FsyncPolicy::Batch) active_.sync(dirty_begin_, dirty_end_ - dirty_begin_);
        dirty_begin_ = kNone;
        ++commits_;
    }

    // Delete whole segments whose records are all <= seq (never the active segment).
    std::size_t retire_through(std::uint64_t seq) {
        std::size_t removed = 0;
        while (segments_.size() > 1 && (segments_.front().count == 0 || segments_.front().last() <= seq)) {
            std::error_code ec;
            std::filesystem::remove(segments_.front().path, ec);
            if (ec) break;
            segments_.erase(segments_.begin());
            ++removed;
        }
        if (removed > 0 && opt_.fsync == FsyncPolicy::Batch) io::fsync_dir(opt_.dir);
        return removed;
    }

    [[nodiscard]] std::uint64_t next_seq() const noexcept { return next_seq_; }
    [[nodiscard]] std::uint64_t last_seq() const noexcept { return last_seq_; }  // 0 = nothing appended ever
    [[nodiscard]] std::uint64_t first_seq() const noexcept {
        for (const Segment& s : segments_)
            if (s.count > 0) return s.base;
        return 0;
    }
    [[nodiscard]] std::size_t segment_count() const noexcept { return segments_.size(); }
    [[nodiscard]] std::uint64_t commits() const noexcept { return commits_; }
    [[nodiscard]] const JournalScan& scan() const noexcept { return scan_; }
    [[nodiscard]] const JournalOptions& options() const noexcept { return opt_; }

    [[nodiscard]] static std::string segment_name(std::uint64_t base) {
        char buf[32];
        std::snprintf(buf, sizeof buf, "wal-%020llu.log", static_cast<unsigned long long>(base));
        return buf;
    }

private:
    [[nodiscard]] static std::uint32_t record_crc(const std::byte* rec) noexcept {
        // seq (bytes 0..7), then size + cmd (bytes 12..71); the crc field itself is skipped.
        return crc32c(rec + 12, kRec - 12, crc32c(rec, 8));
    }

    [[nodiscard]] static bool parse_segment_name(const std::string& name, std::uint64_t& base) {
        if (name.size() != 28 || name.rfind("wal-", 0) != 0 || name.substr(24) != ".log") return false;
        std::uint64_t v = 0;
        for (std::size_t i = 4; i < 24; ++i) {
            if (name[i] < '0' || name[i] > '9') return false;
            v = v * 10 + static_cast<std::uint64_t>(name[i] - '0');
        }
        base = v;
        return true;
    }

    void discard(const std::filesystem::path& p) {
        std::filesystem::path to = p;
        to += ".discarded";
        std::error_code ec;
        std::filesystem::rename(p, to, ec);
        ++scan_.discarded_segments;
    }

    // Scan the directory, validate every segment in order, and stop at the first break.
    void open_existing() {
        std::vector<Segment> found;
        for (const auto& e : std::filesystem::directory_iterator(opt_.dir)) {
            std::uint64_t base = 0;
            if (e.is_regular_file() && parse_segment_name(e.path().filename().string(), base))
                found.push_back({e.path(), base, 0, 0});
        }
        std::sort(found.begin(), found.end(), [](const Segment& a, const Segment& b) { return a.base < b.base; });

        bool broken = false;
        std::uint64_t expect = 0;  // base the next segment must have (0 = first segment, any)
        for (Segment& s : found) {
            if (broken) {
                discard(s.path);
                continue;
            }
            const auto fsize = static_cast<std::size_t>(std::filesystem::file_size(s.path));
            Header h{};
            io::MappedFile m;
            if (fsize >= kHeaderSize) {
                m = io::MappedFile::open(s.path, fsize);
                std::memcpy(&h, m.data(), sizeof h);
            }
            const bool header_ok = fsize >= kHeaderSize && std::memcmp(h.magic, kMagic, 8) == 0 &&
                                   h.version == kVersion && h.record_size == kRec && h.base_seq == s.base &&
                                   h.capacity > 0 && fsize >= kHeaderSize + h.capacity * kRec &&
                                   (expect == 0 || h.base_seq == expect);
            if (!header_ok) {
                m.close();
                broken = true;
                discard(s.path);
                continue;
            }
            s.capacity = h.capacity;
            s.count = count_valid(m.data(), s);
            if (s.count < s.capacity) {
                wipe_tail(m, kHeaderSize + s.count * kRec);
                broken = true;  // a partially filled segment must be the last one
            }
            expect = s.base + s.count;
            segments_.push_back(s);
        }

        if (segments_.empty()) return;
        const Segment& last = segments_.back();
        next_seq_ = last.base + last.count;
        last_seq_ = next_seq_ - 1;
        if (last.count < last.capacity) {
            active_ = io::MappedFile::open(last.path, kHeaderSize + last.capacity * kRec);
            active_idx_ = last.count;
            active_cap_ = last.capacity;
        }
    }

    [[nodiscard]] static std::uint64_t count_valid(const std::byte* data, const Segment& s) noexcept {
        for (std::uint64_t i = 0; i < s.capacity; ++i) {
            const std::byte* p = data + kHeaderSize + i * kRec;
            JournalRecord r;
            std::memcpy(&r, p, kRec);
            if (r.seq != s.base + i || r.size != sizeof(Command) || r.crc != record_crc(p)) return i;
        }
        return s.capacity;
    }

    // Zero everything from `from` to the last non-zero byte of the segment.
    void wipe_tail(io::MappedFile& m, std::size_t from) {
        std::size_t last = m.size();
        while (last > from && m.data()[last - 1] == std::byte{0}) --last;
        if (last == from) return;
        scan_.torn_tail = true;
        std::memset(m.data() + from, 0, last - from);
        m.sync(from, last - from);
    }

    void roll() {
        if (active_.is_open()) {
            commit();
            active_.close();
        }
        const std::uint64_t base = next_seq_;
        const std::uint64_t cap = opt_.segment_records;
        const std::filesystem::path path = opt_.dir / segment_name(base);
        const std::size_t size = kHeaderSize + cap * kRec;
        active_ = io::MappedFile::open(path, size);
        // Pre-fault every page now (a write, so the page is mapped writable) so that
        // appends never take a page fault on the matching thread.
        const std::size_t page = io::MappedFile::page_size();
        for (std::size_t off = 0; off < size; off += page) active_.data()[off] = std::byte{0};
        Header h{};
        std::memcpy(h.magic, kMagic, 8);
        h.version = kVersion;
        h.record_size = static_cast<std::uint32_t>(kRec);
        h.base_seq = base;
        h.capacity = cap;
        std::memcpy(active_.data(), &h, sizeof h);
        if (opt_.fsync == FsyncPolicy::Batch) {
            active_.sync(0, kHeaderSize);
            io::fsync_dir(opt_.dir);  // the new directory entry must be durable too
        }
        segments_.push_back({path, base, 0, cap});
        active_idx_ = 0;
        active_cap_ = cap;
    }

    JournalOptions opt_;
    std::vector<Segment> segments_;
    io::MappedFile active_;
    std::uint64_t active_idx_ = 0;
    std::uint64_t active_cap_ = 0;
    std::uint64_t next_seq_ = 1;
    std::uint64_t last_seq_ = 0;
    std::size_t dirty_begin_ = kNone;
    std::size_t dirty_end_ = 0;
    std::uint64_t commits_ = 0;
    JournalScan scan_;
};

}  // namespace meridian
