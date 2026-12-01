// Tests for durability: CRC-32C, the write-ahead journal, snapshots, and crash recovery
// of the threaded engine.
#include <atomic>
#include <cstring>
#include <filesystem>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "meridian/crc32c.hpp"
#include "meridian/engine.hpp"
#include "meridian/journal.hpp"
#include "meridian/nse/exchange.hpp"
#include "meridian/snapshot.hpp"
#include "nse_fixtures.hpp"
#include "test_framework.hpp"

using namespace meridian;
using namespace meridian::nse;
namespace fs = std::filesystem;

namespace {

struct TempDir {
    fs::path path;
    explicit TempDir(const std::string& name) {
        static std::atomic<int> counter{0};
        path = fs::temp_directory_path() /
               ("meridian-" + name + "-" + std::to_string(std::random_device{}()) + "-" + std::to_string(counter++));
        fs::remove_all(path);
        fs::create_directories(path);
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

struct Rec {
    std::vector<ExecReport> ev;
    void on_event(const ExecReport& e) { ev.push_back(e); }
};

Command add_cmd(OrderId id) {
    Command c{};
    c.type = Command::Type::Add;
    c.id = id;
    c.price = 100 + static_cast<Price>(id % 7);
    c.qty = 10;
    return c;
}

std::vector<OrderId> replay_ids(Journal& j, std::uint64_t after) {
    std::vector<OrderId> ids;
    j.replay(after, [&](std::uint64_t, const Command& c) { ids.push_back(c.id); });
    return ids;
}

std::uint32_t record_crc(const JournalRecord& r) {
    const auto* p = reinterpret_cast<const std::byte*>(&r);
    return crc32c(p + 12, sizeof r - 12, crc32c(p, 8));
}

// Overwrite record slot `seq` (in a journal of `seg`-record segments) with `r`.
void poke_record(const fs::path& dir, std::uint64_t seq, std::size_t seg, const JournalRecord& r) {
    const std::uint64_t base = (seq - 1) / seg * seg + 1;
    const fs::path p = dir / Journal::segment_name(base);
    auto m = io::MappedFile::open(p, static_cast<std::size_t>(fs::file_size(p)));
    std::memcpy(m.data() + 64 + (seq - base) * sizeof(JournalRecord), &r, sizeof r);
}

// Drive a threaded engine: push cmds (with a Snapshot control command after the
// positions listed in snap_after), stop, and return every report.
template <class Eng>
std::vector<ExecReport> drive(Eng& eng, const std::vector<Command>& cmds, std::size_t from, std::size_t to,
                              const std::vector<std::size_t>& snap_after = {}) {
    std::thread t([&] { eng.run(-1); });
    std::vector<ExecReport> got;
    auto drain = [&] { return eng.outbound().drain([&](const ExecReport& e) { got.push_back(e); }, 4096); };
    auto push = [&](const Command& c) {
        while (!eng.inbound().try_push(c)) drain();
    };
    std::size_t k = 0;
    for (std::size_t i = from; i < to; ++i) {
        push(cmds[i]);
        while (k < snap_after.size() && snap_after[k] == i + 1) {
            push(Eng::control(Command::Type::Snapshot));
            ++k;
        }
    }
    push(Eng::control(Command::Type::Stop));
    while (!eng.finished()) drain();
    t.join();
    while (drain() > 0) {
    }
    return got;
}

}  // namespace

// ============================================================ checksums

TEST(crc32c_known_vectors_and_chaining) {
    const char* s = "123456789";
    CHECK_EQ(crc32c(s, 9), 0xE3069283u);  // the standard CRC-32C check value
    CHECK_EQ(crc32c(s, 0), 0u);
    CHECK_EQ(crc32c(s + 4, 5, crc32c(s, 4)), crc32c(s, 9));
    unsigned char zeros[32] = {};
    CHECK_EQ(crc32c(zeros, 32), 0x8A9136AAu);  // iSCSI test vector (RFC 3720 B.4)
}

// ============================================================ journal

TEST(journal_roundtrip_across_segments) {
    TempDir d("wal-rt");
    {
        Journal j({d.path, 16, FsyncPolicy::Batch});
        CHECK_EQ(j.next_seq(), 1u);
        for (OrderId i = 1; i <= 100; ++i) CHECK_EQ(j.append(add_cmd(i)), i);
        j.commit();
        CHECK_EQ(j.segment_count(), 7u);  // 6 full segments of 16 + 4 records
        CHECK(j.commits() >= 1);
    }
    {
        Journal j({d.path, 16});
        CHECK_EQ(j.scan().last_seq, 100u);
        CHECK_EQ(j.scan().first_seq, 1u);
        CHECK(!j.scan().torn_tail);
        const auto all = replay_ids(j, 0);
        CHECK_EQ(all.size(), 100u);
        bool in_order = true;
        for (std::size_t i = 0; i < all.size(); ++i) in_order = in_order && all[i] == i + 1;
        CHECK(in_order);
        CHECK_EQ(replay_ids(j, 50).size(), 50u);
        CHECK_EQ(replay_ids(j, 50).front(), 51u);
        CHECK_EQ(replay_ids(j, 100).size(), 0u);
        CHECK_EQ(j.append(add_cmd(101)), 101u);  // continues in the partially filled segment
    }
    Journal j({d.path, 16});
    CHECK_EQ(j.last_seq(), 101u);
    CHECK_EQ(j.segment_count(), 7u);
}

TEST(journal_torn_tail_is_wiped_so_stale_records_cannot_resurface) {
    TempDir d("wal-torn");
    {
        Journal j({d.path, 16});
        for (OrderId i = 1; i <= 40; ++i) j.append(add_cmd(i));
    }
    // Tear record 35 (as if the process died mid-append) while 36..40 stay intact
    // (as if their page reached the disk but 35's did not).
    JournalRecord bad{};
    bad.seq = 35;
    bad.size = sizeof(Command);
    bad.cmd = add_cmd(35);
    bad.crc = record_crc(bad) ^ 1u;
    poke_record(d.path, 35, 16, bad);
    {
        Journal j({d.path, 16});
        CHECK_EQ(j.last_seq(), 34u);
        CHECK(j.scan().torn_tail);
        for (OrderId i = 9000; i < 9003; ++i) j.append(add_cmd(i));  // seq 35, 36, 37
    }
    Journal j({d.path, 16});
    CHECK_EQ(j.last_seq(), 37u);  // not 40: old records 38..40 were wiped on recovery
    CHECK(!j.scan().torn_tail);
    const auto ids = replay_ids(j, 30);
    CHECK_EQ(ids.size(), 7u);
    CHECK_EQ(ids[3], 34u);
    CHECK_EQ(ids[4], 9000u);
    CHECK_EQ(ids[6], 9002u);
}

TEST(journal_break_mid_log_discards_later_segments) {
    TempDir d("wal-break");
    {
        Journal j({d.path, 16});
        for (OrderId i = 1; i <= 40; ++i) j.append(add_cmd(i));  // segments [1..16] [17..32] [33..40]
    }
    JournalRecord bad{};
    bad.seq = 20;  // wrong crc in the middle segment
    poke_record(d.path, 20, 16, bad);
    Journal j({d.path, 16});
    CHECK_EQ(j.last_seq(), 19u);
    CHECK_EQ(j.scan().discarded_segments, 1u);  // [33..40] cannot follow a hole
    CHECK(fs::exists(d.path / (Journal::segment_name(33) + ".discarded")));
    CHECK_EQ(j.append(add_cmd(777)), 20u);
}

TEST(journal_retire_and_gap_detection) {
    TempDir d("wal-gap");
    {
        Journal j({d.path, 16});
        for (OrderId i = 1; i <= 40; ++i) j.append(add_cmd(i));
        CHECK_EQ(j.retire_through(32), 2u);  // [1..16] and [17..32] are covered
        CHECK_EQ(j.first_seq(), 33u);
        CHECK_EQ(j.retire_through(1000), 0u);  // never the active segment
    }
    bool threw = false;
    try {
        Journal j({d.path, 16}, 1);  // recovering from scratch needs seq 1: it is gone
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    {
        Journal j({d.path, 16}, 33);  // a snapshot at seq 32 covers the hole
        CHECK_EQ(replay_ids(j, 32).size(), 8u);
    }
    Journal j({d.path, 16}, 100);  // a snapshot ahead of the whole journal: restart at 100
    CHECK_EQ(j.next_seq(), 100u);
    CHECK_EQ(j.scan().dropped_segments, 1u);
    CHECK_EQ(j.append(add_cmd(1)), 100u);
}

// ============================================================ snapshots

TEST(exchange_snapshot_roundtrip_is_exact_in_every_session) {
    using L = testfx::RandomDayLayout;
    const ExchangeConfig cfg = testfx::three();
    const auto cmds = testfx::random_day(11, 40'000, cfg);
    // Cut in: pre-open (market+limit), limit-only, frozen, after the auction (buffer),
    // deep in continuous trading (stops, icebergs pending), and after the close.
    for (const std::size_t cut : {std::size_t{1500}, L::kEndMarketEntry + 900, L::kClosePreOpen + 20, L::kOpen,
                                  std::size_t{30'000}, cmds.size()}) {
        Rec ra, rb;
        Exchange<Rec> a(cfg, ra);
        for (std::size_t i = 0; i < cut; ++i) a.handle(cmds[i]);

        ByteWriter w;
        a.save(w);
        Exchange<Rec> b(cfg, rb);
        ByteReader r(w.data(), w.size());
        CHECK(b.load(r));
        CHECK(r.at_end());
        ByteWriter w2;
        b.save(w2);
        CHECK(w.bytes() == w2.bytes());  // save(load(x)) == x, byte for byte

        // Same future: identical events and identical quotes.
        ra.ev.clear();
        for (std::size_t i = cut; i < cmds.size(); ++i) {
            a.handle(cmds[i]);
            b.handle(cmds[i]);
        }
        CHECK_EQ(ra.ev.size(), rb.ev.size());
        CHECK(ra.ev == rb.ev);
        for (std::uint32_t i = 0; i < a.instrument_count(); ++i) {
            CHECK_EQ(a.quote(i).volume, b.quote(i).volume);
            CHECK_EQ(a.quote(i).ltp, b.quote(i).ltp);
        }
    }
}

TEST(snapshot_validation_rejects_bad_images) {
    TempDir d("snap-bad");
    const ExchangeConfig cfg = testfx::three();
    const auto cmds = testfx::random_day(5, 5'000, cfg);
    Rec rec;
    Exchange<Rec> ex(cfg, rec);
    for (std::size_t i = 0; i < 8'000; ++i) ex.handle(cmds[i]);

    ByteWriter w;
    begin_snapshot(w);
    ex.save(w);
    finish_snapshot(w, 8'000, ex.snapshot_fingerprint());
    write_snapshot(d.path, 8'000, w);
    const fs::path p = snapshot_path(d.path, 8'000);
    CHECK(read_snapshot(p, ex.snapshot_fingerprint()).has_value());
    CHECK(!read_snapshot(p, ex.snapshot_fingerprint() + 1).has_value());  // other config

    auto bytes = *io::read_file(p);
    bytes[bytes.size() / 2] ^= std::byte{0x40};  // bit rot
    io::write_file_atomic(p, bytes.data(), bytes.size());
    CHECK(!read_snapshot(p, ex.snapshot_fingerprint()).has_value());
    io::write_file_atomic(p, w.data(), w.size() - 3);  // truncated
    CHECK(!read_snapshot(p, ex.snapshot_fingerprint()).has_value());

    // A different configuration has a different fingerprint.
    ExchangeConfig other = cfg;
    other.instruments[1].prev_close += 10;
    Rec r2;
    Exchange<Rec> ex2(other, r2);
    CHECK(ex2.snapshot_fingerprint() != ex.snapshot_fingerprint());

    // load() only into a fresh exchange.
    ByteWriter img;
    ex.save(img);
    ByteReader rd(img.data(), img.size());
    CHECK(!ex.load(rd));
}

// ============================================================ crash recovery

TEST(durable_engine_recovers_after_crash_and_continues_identically) {
    TempDir d("crash");
    const ExchangeConfig cfg = testfx::three();
    const auto cmds = testfx::random_day(21, 50'000, cfg);  // ~55k commands, all journaled types
    constexpr std::size_t kSeg = 4096;
    constexpr std::size_t kCrash = 30'000;
    const DurabilityOptions opt{d.path, FsyncPolicy::None, kSeg, 2};
    using Eng = ExchangeEngine<1024, 8192>;

    // Reference: one uninterrupted exchange.
    Rec ref;
    {
        Exchange<Rec> ex(cfg, ref);
        for (std::size_t i = 0; i < kCrash; ++i) ex.handle(cmds[i]);
        ref.ev.clear();
        for (std::size_t i = kCrash; i < cmds.size(); ++i) ex.handle(cmds[i]);
    }

    // Life 1: journal everything, snapshot twice, then "crash" with a torn half-record
    // left in the slot after the last good one.
    {
        auto e1 = std::make_unique<Eng>(cfg);
        const RecoveryReport fresh = e1->enable_durability(opt);
        CHECK(!fresh.snapshot_loaded);
        CHECK_EQ(fresh.replayed, 0u);
        drive(*e1, cmds, 0, kCrash, {10'000, 20'000});
        CHECK_EQ(e1->snapshots_taken(), 2u);
        CHECK_EQ(e1->snapshot_failures(), 0u);
        CHECK_EQ(e1->journal()->last_seq(), kCrash);
    }
    JournalRecord torn{};
    torn.seq = kCrash + 1;
    torn.size = sizeof(Command);
    torn.cmd = add_cmd(424242);
    torn.crc = 0;  // the crc never made it
    poke_record(d.path, kCrash + 1, kSeg, torn);

    // Keep a copy whose newest snapshot is corrupt: recovery must fall back.
    TempDir d2("crash-fallback");
    fs::copy(d.path, d2.path, fs::copy_options::recursive | fs::copy_options::overwrite_existing);
    {
        const fs::path newest = snapshot_path(d2.path, 20'000);
        auto bytes = io::read_file(newest);
        CHECK(bytes.has_value());
        if (!bytes) {
            for (const auto& e : fs::directory_iterator(d.path)) std::printf("  d : %s\n", e.path().string().c_str());
            for (const auto& e : fs::directory_iterator(d2.path)) std::printf("  d2: %s\n", e.path().string().c_str());
            return;
        }
        (*bytes)[100] ^= std::byte{1};
        io::write_file_atomic(newest, bytes->data(), bytes->size());
    }

    // Life 2: recover and carry on.
    {
        auto e2 = std::make_unique<Eng>(cfg);
        const RecoveryReport rep = e2->enable_durability(opt);
        CHECK(rep.snapshot_loaded);
        CHECK_EQ(rep.snapshot_seq, 20'000u);
        CHECK_EQ(rep.replayed, kCrash - 20'000);
        CHECK_EQ(rep.next_seq, kCrash + 1);
        CHECK(rep.journal.torn_tail);
        // Snapshots at 10k and 20k are kept, so segments wholly <= 10k were retired.
        CHECK_EQ(rep.journal.first_seq, 2 * kSeg + 1);
        const auto got = drive(*e2, cmds, kCrash, cmds.size());
        CHECK_EQ(got.size(), ref.ev.size());
        CHECK(got == ref.ev);  // the recovered engine is indistinguishable
    }

    // Life 2', from the copy with a corrupt newest image.
    {
        auto e3 = std::make_unique<Eng>(cfg);
        const RecoveryReport rep = e3->enable_durability({d2.path, FsyncPolicy::None, kSeg, 2});
        CHECK(rep.snapshot_loaded);
        CHECK_EQ(rep.snapshots_rejected, 1u);
        CHECK_EQ(rep.snapshot_seq, 10'000u);
        CHECK_EQ(rep.replayed, kCrash - 10'000);
        const auto got = drive(*e3, cmds, kCrash, cmds.size());
        CHECK(got == ref.ev);
    }
}

TEST(durable_single_book_engine_recovers_by_full_replay) {
    // BookCore has no snapshot support: the journal alone rebuilds it.
    TempDir d("book");
    using Eng = MatchingEngine<256, 1024>;
    BookConfig cfg;
    cfg.min_price = 1;
    cfg.max_price = 1000;
    cfg.max_orders = 10'000;
    std::vector<Command> cmds;
    std::mt19937_64 rng(3);
    for (OrderId id = 1; id <= 3000; ++id) {
        Command c{};
        c.type = (id > 10 && rng() % 4 == 0) ? Command::Type::Cancel : Command::Type::Add;
        c.id = c.type == Command::Type::Cancel ? 1 + rng() % (id - 1) : id;
        c.side = (rng() & 1) ? Side::Buy : Side::Sell;
        c.price = 480 + static_cast<Price>(rng() % 40);
        c.qty = 1 + static_cast<Qty>(rng() % 50);
        cmds.push_back(c);
    }
    struct L {
        std::vector<ExecReport>* out;
        void on_event(const ExecReport& e) { out->push_back(e); }
    };
    std::vector<ExecReport> ref;
    {
        L l{&ref};
        OrderBook<L> book(cfg, l);
        for (std::size_t i = 0; i < 2000; ++i) book.add(cmds[i].id, cmds[i].side, OrderType::Limit, cmds[i].price, cmds[i].qty);
        ref.clear();
        for (std::size_t i = 2000; i < cmds.size(); ++i) {
            if (cmds[i].type == Command::Type::Cancel) book.cancel(cmds[i].id);
            else book.add(cmds[i].id, cmds[i].side, OrderType::Limit, cmds[i].price, cmds[i].qty);
        }
    }
    // Same commands through the engine (BookCore maps Command -> book calls identically).
    for (std::size_t i = 0; i < 2000; ++i) cmds[i].type = Command::Type::Add;
    {
        auto e = std::make_unique<Eng>(cfg);
        e->enable_durability({d.path, FsyncPolicy::Batch, 512, 2});
        drive(*e, cmds, 0, 2000, {1000});  // the Snapshot command is a no-op for BookCore
        CHECK_EQ(e->snapshots_taken(), 0u);
    }
    auto e = std::make_unique<Eng>(cfg);
    const RecoveryReport rep = e->enable_durability({d.path, FsyncPolicy::Batch, 512, 2});
    CHECK(!rep.snapshot_loaded);
    CHECK_EQ(rep.replayed, 2000u);
    const auto got = drive(*e, cmds, 2000, cmds.size());
    CHECK(got == ref);
}
