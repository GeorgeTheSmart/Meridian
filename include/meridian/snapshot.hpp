#pragma once
// Snapshots: a point-in-time image of the matching engine's state, so recovery
// replays only the journal suffix written after it instead of the whole day.
//
// File: snap-<seq, 20 digits>.snap = 40-byte header + payload.
//   header : "APXSNAP1", version, CRC-32C(payload), seq, config fingerprint, payload length
//   seq    : the last journal sequence number the image includes. Recovery = load the
//            image, then replay journal records seq+1, seq+2, ...
//   fingerprint : hash of the instrument set and capacities. An image is only loaded into
//            an engine built from the same configuration (a symbol added or a shard
//            re-balanced invalidates it; recovery then falls back to an older image or a
//            full replay).
//
// Written with write-temp + fsync + rename, so a crash mid-write leaves the previous
// image intact. The newest few images are kept: if the newest is unreadable, recovery
// uses an older one and replays more journal.
//
// The payload is produced by the core's save(ByteWriter&) on the matching thread, at a
// command boundary, so it is a consistent cut by construction (no locks, no copy-on-write).
// The cost is a pause proportional to the number of open orders; see DESIGN.md §8 for
// the ways to take it off the critical path.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "meridian/crc32c.hpp"
#include "meridian/io/mapped_file.hpp"

namespace meridian {

class ByteWriter {
public:
    void clear() noexcept { buf_.clear(); }

    template <class T>
    void put(const T& v) {
        static_assert(std::is_trivially_copyable_v<T>);
        put_bytes(&v, sizeof(T));
    }
    void put_bytes(const void* p, std::size_t n) {
        const std::size_t o = buf_.size();
        buf_.resize(o + n);
        if (n) std::memcpy(buf_.data() + o, p, n);
    }
    void patch(std::size_t offset, const void* p, std::size_t n) noexcept { std::memcpy(buf_.data() + offset, p, n); }

    [[nodiscard]] const std::byte* data() const noexcept { return buf_.data(); }
    [[nodiscard]] std::size_t size() const noexcept { return buf_.size(); }
    [[nodiscard]] const std::vector<std::byte>& bytes() const noexcept { return buf_; }

private:
    std::vector<std::byte> buf_;
};

// Bounds-checked reader: any short read latches ok() = false and returns zeros.
class ByteReader {
public:
    ByteReader(const std::byte* p, std::size_t n) noexcept : p_(p), end_(p + n) {}

    template <class T>
    T get() noexcept {
        static_assert(std::is_trivially_copyable_v<T>);
        T v{};
        get_bytes(&v, sizeof(T));
        return v;
    }
    bool get_bytes(void* dst, std::size_t n) noexcept {
        if (!ok_ || static_cast<std::size_t>(end_ - p_) < n) {
            ok_ = false;
            return false;
        }
        if (n) std::memcpy(dst, p_, n);
        p_ += n;
        return true;
    }
    void fail() noexcept { ok_ = false; }
    [[nodiscard]] bool ok() const noexcept { return ok_; }
    [[nodiscard]] bool at_end() const noexcept { return ok_ && p_ == end_; }

private:
    const std::byte* p_;
    const std::byte* end_;
    bool ok_ = true;
};

// FNV-1a, for configuration fingerprints. Only feed it scalars and strings (never a
// struct with padding bytes).
struct Fnv1a {
    std::uint64_t h = 0xcbf29ce484222325ull;
    void add(const void* p, std::size_t n) noexcept {
        const auto* b = static_cast<const unsigned char*>(p);
        for (std::size_t i = 0; i < n; ++i) {
            h ^= b[i];
            h *= 0x100000001b3ull;
        }
    }
    template <class T>
    void value(T v) noexcept {
        static_assert(std::is_scalar_v<T>);
        add(&v, sizeof v);
    }
    void string(std::string_view s) noexcept {
        value<std::uint64_t>(s.size());
        add(s.data(), s.size());
    }
};

struct SnapshotHeader {
    char magic[8];
    std::uint32_t version;
    std::uint32_t crc;  // CRC-32C of the payload
    std::uint64_t seq;
    std::uint64_t fingerprint;
    std::uint64_t payload_len;
};
static_assert(sizeof(SnapshotHeader) == 40);

inline constexpr char kSnapshotMagic[8] = {'A', 'P', 'X', 'S', 'N', 'A', 'P', '1'};
inline constexpr std::uint32_t kSnapshotVersion = 1;

[[nodiscard]] inline std::filesystem::path snapshot_path(const std::filesystem::path& dir, std::uint64_t seq) {
    char buf[40];
    std::snprintf(buf, sizeof buf, "snap-%020llu.snap", static_cast<unsigned long long>(seq));
    return dir / buf;
}

// Start an image: reserve the header so the payload can be serialised in place.
inline void begin_snapshot(ByteWriter& w) {
    w.clear();
    w.put(SnapshotHeader{});
}

// Seal an image built with begin_snapshot(): fill in the header.
inline void finish_snapshot(ByteWriter& w, std::uint64_t seq, std::uint64_t fingerprint) noexcept {
    SnapshotHeader h{};
    std::memcpy(h.magic, kSnapshotMagic, 8);
    h.version = kSnapshotVersion;
    h.seq = seq;
    h.fingerprint = fingerprint;
    h.payload_len = w.size() - sizeof(SnapshotHeader);
    h.crc = crc32c(w.data() + sizeof(SnapshotHeader), h.payload_len);
    w.patch(0, &h, sizeof h);
}

inline void write_snapshot(const std::filesystem::path& dir, std::uint64_t seq, const ByteWriter& sealed) {
    io::write_file_atomic(snapshot_path(dir, seq), sealed.data(), sealed.size());
}

struct SnapshotImage {
    std::uint64_t seq = 0;
    std::vector<std::byte> bytes;  // header + payload
    [[nodiscard]] ByteReader payload() const noexcept {
        return {bytes.data() + sizeof(SnapshotHeader), bytes.size() - sizeof(SnapshotHeader)};
    }
};

// Snapshot files in `dir`, newest first.
[[nodiscard]] inline std::vector<std::pair<std::uint64_t, std::filesystem::path>> list_snapshots(
    const std::filesystem::path& dir) {
    std::vector<std::pair<std::uint64_t, std::filesystem::path>> out;
    std::error_code ec;
    if (!std::filesystem::is_directory(dir, ec)) return out;
    for (const auto& e : std::filesystem::directory_iterator(dir)) {
        const std::string n = e.path().filename().string();
        if (n.size() != 30 || n.rfind("snap-", 0) != 0 || n.substr(25) != ".snap") continue;
        std::uint64_t seq = 0;
        bool digits = true;
        for (std::size_t i = 5; i < 25; ++i) {
            if (n[i] < '0' || n[i] > '9') digits = false;
            seq = seq * 10 + static_cast<std::uint64_t>(n[i] - '0');
        }
        if (digits) out.emplace_back(seq, e.path());
    }
    std::sort(out.begin(), out.end(), [](const auto& a, const auto& b) { return a.first > b.first; });
    return out;
}

// Read and fully validate one image (magic, version, length, CRC, fingerprint).
[[nodiscard]] inline std::optional<SnapshotImage> read_snapshot(const std::filesystem::path& path,
                                                               std::uint64_t expected_fingerprint) {
    auto bytes = io::read_file(path);
    if (!bytes || bytes->size() < sizeof(SnapshotHeader)) return std::nullopt;
    SnapshotHeader h;
    std::memcpy(&h, bytes->data(), sizeof h);
    if (std::memcmp(h.magic, kSnapshotMagic, 8) != 0 || h.version != kSnapshotVersion) return std::nullopt;
    if (h.payload_len != bytes->size() - sizeof(SnapshotHeader)) return std::nullopt;
    if (h.fingerprint != expected_fingerprint) return std::nullopt;
    if (crc32c(bytes->data() + sizeof(SnapshotHeader), h.payload_len) != h.crc) return std::nullopt;
    return SnapshotImage{h.seq, std::move(*bytes)};
}

// Keep the newest `keep` images, delete the rest. Returns the seq through which the
// journal may be retired: that of the oldest image kept, once `keep` images exist.
// Until then it returns 0 (retire nothing), so that if the only image turns out to be
// unreadable, a full replay from seq 1 is still possible.
inline std::uint64_t prune_snapshots(const std::filesystem::path& dir, std::size_t keep) {
    const auto all = list_snapshots(dir);
    for (std::size_t i = keep; i < all.size(); ++i) {
        std::error_code ec;
        std::filesystem::remove(all[i].second, ec);
    }
    if (keep == 0 || all.size() < keep) return 0;
    return all[keep - 1].first;
}

}  // namespace meridian
