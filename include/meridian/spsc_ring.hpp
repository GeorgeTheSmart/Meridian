#pragma once
// Bounded single-producer / single-consumer lock-free ring buffer.
//
//  * Wait-free for both sides: one relaxed load, one acquire load (only when
//    the cached index says full/empty), one release store per operation.
//  * Producer-owned and consumer-owned fields sit on separate 64-byte cache
//    lines (alignas(64)) so the two cores never false-share.
//  * Each side keeps a *cached* copy of the other side's index and only
//    re-reads the shared atomic when the cache says the ring is full/empty.
//    This removes most cross-core cache-line transfers in steady state.
//  * Capacity is a power of two, so wrap-around is a mask, not a modulo.
//  * Indices are monotonically increasing 64-bit counters (never wrap in practice).
//
// Memory ordering: the producer writes the slot then publishes with a
// release-store of tail_; the consumer acquire-loads tail_ before reading the
// slot. Symmetrically for head_ when the producer checks for free space.

#include <array>
#include <atomic>
#include <cstddef>
#include <type_traits>

#include "meridian/types.hpp"

namespace meridian {

template <class T, std::size_t Capacity>
class SpscRing {
    static_assert(Capacity >= 2 && (Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>, "ring slots are copied with plain stores");
    static constexpr std::size_t kMask = Capacity - 1;

public:
    SpscRing() = default;
    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    // ---- producer side
    bool try_push(const T& v) noexcept {
        return try_push_with([&](T& slot) noexcept { slot = v; return true; });
    }

    // Construct/decode directly into the slot (zero-copy enqueue). `fill(T&)`
    // returns false to abandon the push without publishing anything.
    template <class F>
    bool try_push_with(F&& fill) noexcept {
        const std::size_t t = tail_.load(std::memory_order_relaxed);
        if (t - cached_head_ == Capacity) [[unlikely]] {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (t - cached_head_ == Capacity) return false;  // full
        }
        if (!fill(buf_[t & kMask])) return false;
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    // Producer only: is there room for one more item? Free space only grows until this
    // producer pushes, so `true` guarantees the next try_push succeeds. That lets a
    // router fan one command out to several rings all-or-nothing.
    [[nodiscard]] bool can_push() noexcept {
        const std::size_t t = tail_.load(std::memory_order_relaxed);
        if (t - cached_head_ == Capacity) cached_head_ = head_.load(std::memory_order_acquire);
        return t - cached_head_ < Capacity;
    }

    // ---- consumer side
    bool try_pop(T& out) noexcept {
        return drain([&](const T& v) noexcept { out = v; }, 1) == 1;
    }

    // Process up to `max` items in place, then publish the new head once.
    // Batching amortises the release-store (and the cache-line transfer it
    // causes) over many messages.
    template <class F>
    std::size_t drain(F&& f, std::size_t max) noexcept(noexcept(f(std::declval<const T&>()))) {
        const std::size_t h = head_.load(std::memory_order_relaxed);
        std::size_t avail = cached_tail_ - h;
        if (avail == 0) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            avail = cached_tail_ - h;
            if (avail == 0) return 0;
        }
        const std::size_t n = avail < max ? avail : max;
        for (std::size_t i = 0; i < n; ++i) f(buf_[(h + i) & kMask]);
        head_.store(h + n, std::memory_order_release);
        return n;
    }

    // Approximate (racy by nature) -- for monitoring only.
    [[nodiscard]] std::size_t size_approx() const noexcept {
        return tail_.load(std::memory_order_acquire) - head_.load(std::memory_order_acquire);
    }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }

private:
    // Producer-owned cache line.
    alignas(kCacheLine) std::atomic<std::size_t> tail_{0};
    std::size_t cached_head_ = 0;
    // Consumer-owned cache line.
    alignas(kCacheLine) std::atomic<std::size_t> head_{0};
    std::size_t cached_tail_ = 0;
    // Slots start on their own line.
    alignas(kCacheLine) std::array<T, Capacity> buf_{};
};

}  // namespace meridian
