#pragma once
// Compact little-endian binary order-entry protocol + zero-copy decoder.
//
// Wire format (packed, little-endian; every message starts with a 2-byte header):
//
//   Header  : u8 type, u8 length (total message length incl. header)
//   'A' New : u64 order_id, u32 trader, u32 instrument, i64 price, i64 trigger, u32 qty,
//             u32 disclosed, u8 side, u8 ord_type, u8 validity, u8 stp                     (46 bytes)
//   'X' Cxl : u64 order_id, u32 instrument                                                  (14 bytes)
//   'M' Mod : u64 order_id, u32 instrument, i64 new_price, i64 new_trigger, u32 new_qty     (34 bytes)
//   'S' Ses : u8 session_action                                                             ( 3 bytes)
//
// Exchange -> client (execution report, sent by the TCP order gateway):
//   'E' Rpt : u8 event, u8 side, u8 reason, u32 instrument, u64 order_id, u64 counter_id,
//             i64 price, u32 qty, u32 leaves, u32 counter_leaves, u64 ts                    (53 bytes)
//
// The decoder reads fields straight out of the receive buffer and writes them
// straight into the destination (typically an SPSC ring slot): no intermediate
// strings, objects, or heap allocations. Field loads go through std::memcpy,
// which compiles to a single unaligned mov on x86/ARM and avoids the undefined
// behaviour of reinterpret_cast-ing a packed buffer.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "meridian/events.hpp"
#include "meridian/types.hpp"

namespace meridian {

static_assert(std::endian::native == std::endian::little, "wire protocol assumes a little-endian host");

// Internal command handed from the gateway thread to the matching thread.
// Stop and Snapshot are engine control commands: they never come off the wire and
// are not journaled (they change no exchange state).
struct Command {
    enum class Type : std::uint8_t {
        Add, Cancel, Modify, Session,
        Stop,      // shut the engine down
        Snapshot,  // write a state image at this point in the command stream (durable engines)
    };
    Type      type     = Type::Add;
    Side      side     = Side::Buy;
    OrderType ord_type = OrderType::Limit;
    Validity  validity = Validity::Day;
    StpMode   stp      = StpMode::CancelPassive;
    std::uint8_t session_action = 0;
    TraderId  trader     = 0;   // client id (self-trade prevention key)
    std::uint32_t instrument = 0;
    OrderId   id       = 0;
    Price     price    = 0;
    Price     trigger  = 0;     // stop-loss trigger price
    Qty       qty      = 0;
    Qty       disclosed = 0;
    std::uint64_t ts   = 0;     // ingress timestamp (ns), for latency measurement
};
static_assert(sizeof(Command) == 56);

// Commands that change exchange state, and therefore go into the write-ahead log.
[[nodiscard]] constexpr bool is_journaled(Command::Type t) noexcept {
    return t == Command::Type::Add || t == Command::Type::Cancel || t == Command::Type::Modify ||
           t == Command::Type::Session;
}

namespace wire {

enum : std::uint8_t { kAdd = 'A', kCancel = 'X', kModify = 'M', kSession = 'S', kReport = 'E' };

inline constexpr std::size_t kHeaderLen  = 2;
inline constexpr std::size_t kAddLen     = kHeaderLen + 8 + 4 + 4 + 8 + 8 + 4 + 4 + 4;  // 46
inline constexpr std::size_t kCancelLen  = kHeaderLen + 8 + 4;                          // 14
inline constexpr std::size_t kModifyLen  = kHeaderLen + 8 + 4 + 8 + 8 + 4;              // 34
inline constexpr std::size_t kSessionLen = kHeaderLen + 1;                              //  3
inline constexpr std::size_t kReportLen  = kHeaderLen + 3 + 4 + 8 + 8 + 8 + 4 + 4 + 4 + 8;  // 53

template <class T>
inline T load(const std::byte* p) noexcept {
    T v;
    std::memcpy(&v, p, sizeof(T));
    return v;
}

template <class T>
inline void store(std::byte* p, T v) noexcept {
    std::memcpy(p, &v, sizeof(T));
}

enum class DecodeStatus : std::uint8_t { Ok, Incomplete, Malformed };

struct DecodeResult {
    DecodeStatus status;
    std::size_t consumed;  // bytes consumed when Ok
};

// Decode exactly one message from [p, p+avail) into `out`.
[[nodiscard]] inline DecodeResult decode(const std::byte* p, std::size_t avail, Command& out) noexcept {
    if (avail < kHeaderLen) [[unlikely]] return {DecodeStatus::Incomplete, 0};
    const auto type = load<std::uint8_t>(p);
    const auto len  = load<std::uint8_t>(p + 1);
    if (len < kHeaderLen) [[unlikely]] return {DecodeStatus::Malformed, 0};
    if (avail < len) [[unlikely]] return {DecodeStatus::Incomplete, 0};

    const std::byte* b = p + kHeaderLen;
    switch (type) {
        case kAdd: {
            if (len != kAddLen) [[unlikely]] return {DecodeStatus::Malformed, 0};
            const auto side = load<std::uint8_t>(b + 40);
            const auto ot   = load<std::uint8_t>(b + 41);
            const auto val  = load<std::uint8_t>(b + 42);
            const auto stp  = load<std::uint8_t>(b + 43);
            if (side > 1 || ot > 4 || val > 1 || stp > 1) [[unlikely]] return {DecodeStatus::Malformed, 0};
            out.type       = Command::Type::Add;
            out.id         = load<std::uint64_t>(b);
            out.trader     = load<std::uint32_t>(b + 8);
            out.instrument = load<std::uint32_t>(b + 12);
            out.price      = load<std::int64_t>(b + 16);
            out.trigger    = load<std::int64_t>(b + 24);
            out.qty        = load<std::uint32_t>(b + 32);
            out.disclosed  = load<std::uint32_t>(b + 36);
            out.side       = static_cast<Side>(side);
            out.ord_type   = static_cast<OrderType>(ot);
            out.validity   = static_cast<Validity>(val);
            out.stp        = static_cast<StpMode>(stp);
            return {DecodeStatus::Ok, len};
        }
        case kCancel: {
            if (len != kCancelLen) [[unlikely]] return {DecodeStatus::Malformed, 0};
            out.type       = Command::Type::Cancel;
            out.id         = load<std::uint64_t>(b);
            out.instrument = load<std::uint32_t>(b + 8);
            return {DecodeStatus::Ok, len};
        }
        case kModify: {
            if (len != kModifyLen) [[unlikely]] return {DecodeStatus::Malformed, 0};
            out.type       = Command::Type::Modify;
            out.id         = load<std::uint64_t>(b);
            out.instrument = load<std::uint32_t>(b + 8);
            out.price      = load<std::int64_t>(b + 12);
            out.trigger    = load<std::int64_t>(b + 20);
            out.qty        = load<std::uint32_t>(b + 28);
            return {DecodeStatus::Ok, len};
        }
        case kSession: {
            if (len != kSessionLen) [[unlikely]] return {DecodeStatus::Malformed, 0};
            out.type = Command::Type::Session;
            out.session_action = load<std::uint8_t>(b);
            return {DecodeStatus::Ok, len};
        }
        default:
            return {DecodeStatus::Malformed, 0};
    }
}

// ---- Encoders (used by clients, tests and the benchmark; not on the hot path)

inline std::byte* grow(std::vector<std::byte>& buf, std::size_t n, std::uint8_t type) {
    const std::size_t o = buf.size();
    buf.resize(o + n);
    std::byte* p = buf.data() + o;
    store<std::uint8_t>(p, type);
    store<std::uint8_t>(p + 1, static_cast<std::uint8_t>(n));
    return p + kHeaderLen;
}

inline void encode_add(std::vector<std::byte>& buf, OrderId id, TraderId trader, Price price, Qty qty, Side side,
                       OrderType type, std::uint32_t instrument = 0, Price trigger = 0, Qty disclosed = 0,
                       Validity validity = Validity::Day, StpMode stp = StpMode::CancelPassive) {
    std::byte* b = grow(buf, kAddLen, kAdd);
    store<std::uint64_t>(b, id);
    store<std::uint32_t>(b + 8, trader);
    store<std::uint32_t>(b + 12, instrument);
    store<std::int64_t>(b + 16, price);
    store<std::int64_t>(b + 24, trigger);
    store<std::uint32_t>(b + 32, qty);
    store<std::uint32_t>(b + 36, disclosed);
    store<std::uint8_t>(b + 40, static_cast<std::uint8_t>(side));
    store<std::uint8_t>(b + 41, static_cast<std::uint8_t>(type));
    store<std::uint8_t>(b + 42, static_cast<std::uint8_t>(validity));
    store<std::uint8_t>(b + 43, static_cast<std::uint8_t>(stp));
}

inline void encode_cancel(std::vector<std::byte>& buf, OrderId id, std::uint32_t instrument = 0) {
    std::byte* b = grow(buf, kCancelLen, kCancel);
    store<std::uint64_t>(b, id);
    store<std::uint32_t>(b + 8, instrument);
}

inline void encode_modify(std::vector<std::byte>& buf, OrderId id, Price price, Qty qty, std::uint32_t instrument = 0,
                          Price trigger = 0) {
    std::byte* b = grow(buf, kModifyLen, kModify);
    store<std::uint64_t>(b, id);
    store<std::uint32_t>(b + 8, instrument);
    store<std::int64_t>(b + 12, price);
    store<std::int64_t>(b + 20, trigger);
    store<std::uint32_t>(b + 28, qty);
}

inline void encode_session(std::vector<std::byte>& buf, std::uint8_t action) {
    std::byte* b = grow(buf, kSessionLen, kSession);
    store<std::uint8_t>(b, action);
}

inline void encode(std::vector<std::byte>& buf, const Command& c) {
    switch (c.type) {
        case Command::Type::Add:
            encode_add(buf, c.id, c.trader, c.price, c.qty, c.side, c.ord_type, c.instrument, c.trigger, c.disclosed,
                       c.validity, c.stp);
            break;
        case Command::Type::Cancel:  encode_cancel(buf, c.id, c.instrument); break;
        case Command::Type::Modify:  encode_modify(buf, c.id, c.price, c.qty, c.instrument, c.trigger); break;
        case Command::Type::Session: encode_session(buf, c.session_action); break;
        case Command::Type::Stop:
        case Command::Type::Snapshot: break;  // engine-internal, never on the wire
    }
}

// ---- Execution reports (exchange -> client)

// Write one report at `p` (exactly kReportLen bytes).
inline void encode_report(std::byte* p, const ExecReport& r) noexcept {
    store<std::uint8_t>(p, kReport);
    store<std::uint8_t>(p + 1, static_cast<std::uint8_t>(kReportLen));
    std::byte* b = p + kHeaderLen;
    store<std::uint8_t>(b, static_cast<std::uint8_t>(r.type));
    store<std::uint8_t>(b + 1, static_cast<std::uint8_t>(r.side));
    store<std::uint8_t>(b + 2, static_cast<std::uint8_t>(r.reason));
    store<std::uint32_t>(b + 3, r.instrument);
    store<std::uint64_t>(b + 7, r.id);
    store<std::uint64_t>(b + 15, r.counter_id);
    store<std::int64_t>(b + 23, r.price);
    store<std::uint32_t>(b + 31, r.qty);
    store<std::uint32_t>(b + 35, r.leaves);
    store<std::uint32_t>(b + 39, r.counter_leaves);
    store<std::uint64_t>(b + 43, r.ts);
}

inline void encode_report(std::vector<std::byte>& buf, const ExecReport& r) {
    const std::size_t o = buf.size();
    buf.resize(o + kReportLen);
    encode_report(buf.data() + o, r);
}

[[nodiscard]] inline DecodeResult decode_report(const std::byte* p, std::size_t avail, ExecReport& out) noexcept {
    if (avail < kHeaderLen) return {DecodeStatus::Incomplete, 0};
    if (load<std::uint8_t>(p) != kReport || load<std::uint8_t>(p + 1) != kReportLen) return {DecodeStatus::Malformed, 0};
    if (avail < kReportLen) return {DecodeStatus::Incomplete, 0};
    const std::byte* b = p + kHeaderLen;
    const auto type = load<std::uint8_t>(b), side = load<std::uint8_t>(b + 1), reason = load<std::uint8_t>(b + 2);
    if (type > static_cast<std::uint8_t>(EventType::AuctionTrade) || side > 1 ||
        reason > static_cast<std::uint8_t>(RejectReason::EndOfDay))
        return {DecodeStatus::Malformed, 0};
    out.type = static_cast<EventType>(type);
    out.side = static_cast<Side>(side);
    out.reason = static_cast<RejectReason>(reason);
    out.instrument = load<std::uint32_t>(b + 3);
    out.id = load<std::uint64_t>(b + 7);
    out.counter_id = load<std::uint64_t>(b + 15);
    out.price = load<std::int64_t>(b + 23);
    out.qty = load<std::uint32_t>(b + 31);
    out.leaves = load<std::uint32_t>(b + 35);
    out.counter_leaves = load<std::uint32_t>(b + 39);
    out.ts = load<std::uint64_t>(b + 43);
    return {DecodeStatus::Ok, kReportLen};
}

}  // namespace wire
}  // namespace meridian
