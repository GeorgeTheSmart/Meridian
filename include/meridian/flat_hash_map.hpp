#pragma once
// Open-addressing hash map from 64-bit keys to small values (OrderId -> Order*).
//
//  * One flat, pre-sized array: no per-node allocation, lookups touch 1-2
//    cache lines in the common case (vs. a bucket + node pointer chase in
//    std::unordered_map).
//  * Linear probing with a pluggable slot policy:
//      - SequentialIdHash (default): slot = id & mask. Exchanges assign order IDs
//        monotonically and most cancels/modifies target recent orders, so the
//        "live" part of the table is a contiguous, cache-resident window that
//        slides through memory. Measured: ~2x book throughput vs. Fibonacci on
//        the benchmark workload (the scattered version takes a cache miss on
//        nearly every add into a 32 MB table).
//      - FibonacciHash: multiply by 2^64/phi, keep the top bits. Use when IDs are
//        client-chosen/untrusted: identity hashing lets an adversary pick IDs that
//        all collide (k * capacity), degrading probes to O(n).
//  * Backward-shift deletion: no tombstones, so probe lengths do not degrade
//    after millions of insert/erase cycles (exactly the order-book pattern).
//  * Capacity is fixed at construction to >= 2x the max element count, keeping
//    the load factor <= 0.5. insert() fails (returns false) rather than grow.
//
// Key 0 is reserved as the empty-slot marker; OrderId 0 is invalid by protocol.

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace meridian {

struct SequentialIdHash {
    static std::size_t slot(std::uint64_t key, std::size_t mask, unsigned /*shift*/) noexcept {
        return static_cast<std::size_t>(key) & mask;
    }
};

struct FibonacciHash {
    static std::size_t slot(std::uint64_t key, std::size_t /*mask*/, unsigned shift) noexcept {
        return static_cast<std::size_t>((key * 0x9E3779B97F4A7C15ull) >> shift);
    }
};

template <class V, class Hash = SequentialIdHash>
class FlatHashMap {
    struct Entry {
        std::uint64_t key;
        V value;
    };
    static constexpr std::uint64_t kEmpty = 0;

public:
    explicit FlatHashMap(std::size_t max_elements) : max_elements_(max_elements) {
        const std::size_t cap = std::bit_ceil(std::max<std::size_t>(16, max_elements * 2));
        entries_.assign(cap, Entry{kEmpty, V{}});
        mask_ = cap - 1;
        shift_ = 64 - static_cast<unsigned>(std::countr_zero(cap));
    }

    [[nodiscard]] V* find(std::uint64_t key) noexcept {
        if (key == kEmpty) [[unlikely]] return nullptr;
        for (std::size_t i = home(key);; i = (i + 1) & mask_) {
            Entry& e = entries_[i];
            if (e.key == key) return &e.value;
            if (e.key == kEmpty) return nullptr;
        }
    }

    [[nodiscard]] const V* find(std::uint64_t key) const noexcept {
        return const_cast<FlatHashMap*>(this)->find(key);
    }

    [[nodiscard]] bool contains(std::uint64_t key) const noexcept { return find(key) != nullptr; }

    // false if key is 0, already present, or the map is at max_elements.
    bool insert(std::uint64_t key, V value) noexcept {
        if (key == kEmpty || size_ >= max_elements_) [[unlikely]] return false;
        for (std::size_t i = home(key);; i = (i + 1) & mask_) {
            Entry& e = entries_[i];
            if (e.key == key) return false;
            if (e.key == kEmpty) {
                e.key = key;
                e.value = value;
                ++size_;
                return true;
            }
        }
    }

    bool erase(std::uint64_t key) noexcept {
        if (key == kEmpty) [[unlikely]] return false;
        std::size_t i = home(key);
        for (;; i = (i + 1) & mask_) {
            if (entries_[i].key == kEmpty) return false;
            if (entries_[i].key == key) break;
        }
        // Backward-shift: pull later entries of the same probe run into the hole
        // unless their home slot lies cyclically in (hole, j].
        std::size_t j = i;
        for (;;) {
            j = (j + 1) & mask_;
            if (entries_[j].key == kEmpty) break;
            const std::size_t k = home(entries_[j].key);
            const bool stays = (i <= j) ? (i < k && k <= j) : (i < k || k <= j);
            if (stays) continue;
            entries_[i] = entries_[j];
            i = j;
        }
        entries_[i].key = kEmpty;
        --size_;
        return true;
    }

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return entries_.size(); }
    [[nodiscard]] std::size_t max_elements() const noexcept { return max_elements_; }

    // Remove everything, keeping the allocation.
    void clear() noexcept {
        for (Entry& e : entries_) e.key = kEmpty;
        size_ = 0;
    }

private:
    [[nodiscard]] std::size_t home(std::uint64_t key) const noexcept {
        return Hash::slot(key, mask_, shift_);
    }

    std::vector<Entry> entries_;
    std::size_t mask_ = 0;
    unsigned shift_ = 0;
    std::size_t size_ = 0;
    std::size_t max_elements_ = 0;
};

}  // namespace meridian
