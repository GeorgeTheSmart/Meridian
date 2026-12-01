#pragma once
// Counts every global operator new call in the process. Linking
// support/alloc_counter.cpp into an executable replaces the global allocation
// functions, which lets tests and benchmarks *prove* the hot path performs
// zero heap allocations (rather than just claiming it).

#include <cstdint>

namespace meridian::support {
std::uint64_t allocation_count() noexcept;
}
