#pragma once
// Two-level occupancy bitmap over the price ladder.
//
// Problem: price levels live in a flat array indexed by tick. When the best
// level empties we must find the next non-empty level. A naive linear scan
// over empty levels is O(gap) and causes latency spikes on thin books.
//
// Solution: bit i of `leaf_` = "level i is non-empty"; bit w of `summary_` =
// "leaf word w is non-zero". next()/prev() use a single count-trailing/leading
// zeros instruction per word, so finding the next level skips 64 empty ticks
// per leaf-word test and 4096 per summary-word test.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace meridian {

class LevelBitmap {
public:
    static constexpr std::size_t npos = std::numeric_limits<std::size_t>::max();

    explicit LevelBitmap(std::size_t nbits)
        : nbits_(nbits), leaf_((nbits + 63) / 64, 0), summary_((leaf_.size() + 63) / 64, 0) {}

    void set(std::size_t i) noexcept {
        const std::size_t w = i >> 6;
        leaf_[w] |= bit(i);
        summary_[w >> 6] |= bit(w);
    }

    void clear(std::size_t i) noexcept {
        const std::size_t w = i >> 6;
        leaf_[w] &= ~bit(i);
        if (leaf_[w] == 0) summary_[w >> 6] &= ~bit(w);
    }

    [[nodiscard]] bool test(std::size_t i) const noexcept { return (leaf_[i >> 6] >> (i & 63)) & 1u; }

    // Lowest set index >= i, or npos.
    [[nodiscard]] std::size_t next(std::size_t i) const noexcept {
        if (i >= nbits_) return npos;
        const std::size_t w = i >> 6;
        const std::uint64_t word = leaf_[w] & (~std::uint64_t{0} << (i & 63));
        if (word) return (w << 6) | static_cast<std::size_t>(std::countr_zero(word));

        const std::size_t sw = w + 1;
        if (sw >= leaf_.size()) return npos;
        std::size_t s = sw >> 6;
        std::uint64_t sword = summary_[s] & (~std::uint64_t{0} << (sw & 63));
        for (;;) {
            if (sword) {
                const std::size_t lw = (s << 6) | static_cast<std::size_t>(std::countr_zero(sword));
                return (lw << 6) | static_cast<std::size_t>(std::countr_zero(leaf_[lw]));
            }
            if (++s >= summary_.size()) return npos;
            sword = summary_[s];
        }
    }

    // Highest set index <= i, or npos.
    [[nodiscard]] std::size_t prev(std::size_t i) const noexcept {
        if (nbits_ == 0) return npos;
        if (i >= nbits_) i = nbits_ - 1;
        const std::size_t w = i >> 6;
        const std::uint64_t word = leaf_[w] & (~std::uint64_t{0} >> (63 - (i & 63)));
        if (word) return (w << 6) | static_cast<std::size_t>(63 - std::countl_zero(word));

        if (w == 0) return npos;
        const std::size_t sw = w - 1;
        std::size_t s = sw >> 6;
        std::uint64_t sword = summary_[s] & (~std::uint64_t{0} >> (63 - (sw & 63)));
        for (;;) {
            if (sword) {
                const std::size_t lw = (s << 6) | static_cast<std::size_t>(63 - std::countl_zero(sword));
                return (lw << 6) | static_cast<std::size_t>(63 - std::countl_zero(leaf_[lw]));
            }
            if (s == 0) return npos;
            --s;
            sword = summary_[s];
        }
    }

    [[nodiscard]] std::size_t size() const noexcept { return nbits_; }

private:
    static constexpr std::uint64_t bit(std::size_t i) noexcept { return std::uint64_t{1} << (i & 63); }

    std::size_t nbits_;
    std::vector<std::uint64_t> leaf_;
    std::vector<std::uint64_t> summary_;
};

}  // namespace meridian
