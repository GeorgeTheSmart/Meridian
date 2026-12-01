#pragma once
// CRC-32C (Castagnoli), the checksum used by iSCSI, ext4, RocksDB and Kafka.
//
// Used to detect torn or corrupted journal records and snapshot files. On x86-64
// with SSE4.2 (any -march from Nehalem on, including -march=native) it compiles to
// the hardware `crc32` instruction, 8 bytes per instruction; otherwise a
// byte-at-a-time table lookup. Both give identical results.
//
// Chaining: crc32c(b, nb, crc32c(a, na)) == crc32c(a ++ b).

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#if defined(__SSE4_2__) && defined(__x86_64__)
#include <nmmintrin.h>
#define MERIDIAN_CRC32C_HW 1
#endif

namespace meridian {

namespace detail {
constexpr std::array<std::uint32_t, 256> make_crc32c_table() noexcept {
    std::array<std::uint32_t, 256> t{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = (c & 1u) ? (c >> 1) ^ 0x82F63B78u : c >> 1;  // reflected 0x1EDC6F41
        t[i] = c;
    }
    return t;
}
inline constexpr std::array<std::uint32_t, 256> kCrc32cTable = make_crc32c_table();
}  // namespace detail

[[nodiscard]] inline std::uint32_t crc32c(const void* data, std::size_t n, std::uint32_t crc = 0) noexcept {
    const auto* p = static_cast<const unsigned char*>(data);
    crc = ~crc;
#ifdef MERIDIAN_CRC32C_HW
    std::uint64_t c64 = crc;
    while (n >= 8) {
        std::uint64_t v;
        std::memcpy(&v, p, 8);
        c64 = _mm_crc32_u64(c64, v);
        p += 8;
        n -= 8;
    }
    crc = static_cast<std::uint32_t>(c64);
    while (n--) crc = _mm_crc32_u8(crc, *p++);
#else
    while (n--) crc = detail::kCrc32cTable[(crc ^ *p++) & 0xFFu] ^ (crc >> 8);
#endif
    return ~crc;
}

}  // namespace meridian
