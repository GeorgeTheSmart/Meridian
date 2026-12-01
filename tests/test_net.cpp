// Tests for the multi-shard router, the TCP order gateway and the UDP market-data feed.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <thread>
#include <vector>

#include "../bench/nse_workload.hpp"
#include "meridian/net/market_data.hpp"
#include "meridian/net/order_gateway.hpp"
#include "meridian/net/socket.hpp"
#include "meridian/shard_router.hpp"
#include "nse_fixtures.hpp"
#include "test_framework.hpp"

using namespace meridian;
using namespace meridian::nse;
using namespace std::chrono_literals;

namespace {

struct Rec {
    std::vector<ExecReport> ev;
    void on_event(const ExecReport& e) { ev.push_back(e); }
};

using PerInstrument = std::map<std::uint32_t, std::vector<ExecReport>>;

PerInstrument by_instrument(const std::vector<ExecReport>& ev) {
    PerInstrument m;
    for (ExecReport e : ev) {
        e.ts = 0;
        m[e.instrument].push_back(e);
    }
    return m;
}

template <class Sx>
std::vector<ExecReport> run_sharded(Sx& sx, const std::vector<Command>& cmds, std::size_t& unknown_instrument) {
    std::vector<ExecReport> got;
    auto sink = [&](const ExecReport& e) { got.push_back(e); };
    sx.start();
    for (const Command& c : cmds) {
        for (;;) {
            const RouteStatus st = sx.route(c);
            if (st == RouteStatus::Ok) break;
            if (st == RouteStatus::UnknownInstrument) {
                ++unknown_instrument;
                break;
            }
            sx.poll(sink);  // back-pressure: drain, retry
        }
    }
    sx.stop(sink);
    return got;
}

ExchangeConfig bench_cfg(std::size_t n) {
    ExchangeConfig cfg = bench::nse_bench_config(n);
    cfg.max_orders = 1u << 16;
    cfg.max_stop_orders = 1u << 14;
    return cfg;
}

}  // namespace

// ============================================================ shard router

TEST(shard_balance_by_weight_is_lpt) {
    // One hot symbol and ten quiet ones: the hot one gets a shard to itself.
    std::vector<double> w{10, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1};
    const auto a = balance_by_weight(w, 2);
    CHECK_EQ(std::count(a.begin(), a.end(), a[0]), 1);
    std::vector<double> load(2);
    for (std::size_t i = 0; i < w.size(); ++i) load[a[i]] += w[i];
    CHECK_EQ(load[0], load[1]);
}

TEST(sharded_exchange_matches_single_engine_per_instrument) {
    // A full random trading day, including pre-open, the auction and the close, so session
    // broadcasts are exercised. Order ids are made unique: the single engine rejects an id
    // live in *another* instrument, a sharded one cannot see it (the gateway enforces that).
    const ExchangeConfig cfg = testfx::three();
    auto cmds = testfx::random_day(42, 60'000, cfg);
    testfx::make_add_ids_unique(cmds);
    Rec ref;
    {
        Exchange<Rec> ex(cfg, ref);
        for (const Command& c : cmds) ex.handle(c);
    }
    std::size_t ref_unknown = 0;
    for (const auto& e : ref.ev) ref_unknown += e.reason == RejectReason::UnknownInstrument;
    PerInstrument want = by_instrument(ref.ev);
    want.erase(static_cast<std::uint32_t>(cfg.instruments.size()));  // rejected at the router instead

    for (std::uint32_t shards : {1u, 2u, 3u}) {
        ShardedExchange<1024, 4096> sx(cfg, shards);
        std::size_t unknown = 0;
        const auto got = run_sharded(sx, cmds, unknown);
        CHECK_EQ(unknown, ref_unknown);
        CHECK(by_instrument(got) == want);  // every instrument sees exactly the single-engine stream
    }
}

TEST(sharded_exchange_on_continuous_workload_with_custom_assignment) {
    const ExchangeConfig cfg = bench_cfg(12);
    bench::NseWorkloadStats st;
    const auto cmds = bench::generate_nse_workload(80'000, 9, cfg, st);
    Rec ref;
    {
        Exchange<Rec> ex(cfg, ref);
        for (const Command& c : cmds) ex.handle(c);
    }
    std::vector<double> weight(12, 1.0);
    weight[0] = 5;
    ShardedExchange<2048, 8192> sx(cfg, 4, balance_by_weight(weight, 4));
    CHECK_EQ(sx.instruments_of(sx.shard_of(0)).size(), 1u);  // the heavy symbol is alone
    std::size_t unknown = 0;
    const auto got = run_sharded(sx, cmds, unknown);
    CHECK_EQ(unknown, 0u);
    CHECK_EQ(got.size(), ref.ev.size());
    CHECK(by_instrument(got) == by_instrument(ref.ev));
}

TEST(shard_broadcast_is_all_or_nothing) {
    const ExchangeConfig cfg = testfx::three();
    ShardedExchange<4, 16> sx(cfg, 3);  // not started: nothing drains the rings
    Command add{};
    add.type = Command::Type::Add;
    add.instrument = 1;  // shard 1
    int pushed = 0;
    while (sx.route(add) == RouteStatus::Ok) ++pushed;
    CHECK_EQ(pushed, 4);
    Command open{};
    open.type = Command::Type::Session;
    open.session_action = static_cast<std::uint8_t>(SessionAction::OpenContinuous);
    CHECK(sx.route(open) == RouteStatus::Backpressure);
    CHECK_EQ(sx.shard(0).inbound().size_approx(), 0u);  // shard 0 did not get a partial broadcast
    CHECK_EQ(sx.shard(2).inbound().size_approx(), 0u);
    add.instrument = 0;
    CHECK(sx.route(add) == RouteStatus::Ok);
    add.instrument = 3;
    CHECK(sx.route(add) == RouteStatus::UnknownInstrument);
}

// ============================================================ wire + feed

TEST(wire_execution_report_roundtrip) {
    std::mt19937_64 rng(8);
    std::vector<std::byte> buf;
    std::vector<ExecReport> sent;
    for (int i = 0; i < 1000; ++i) {
        ExecReport r;
        r.type = static_cast<EventType>(rng() % 7);
        r.side = static_cast<Side>(rng() % 2);
        r.reason = static_cast<RejectReason>(rng() % 21);
        r.id = rng();
        r.counter_id = rng();
        r.price = static_cast<Price>(rng());
        r.qty = static_cast<Qty>(rng());
        r.leaves = static_cast<Qty>(rng());
        r.counter_leaves = static_cast<Qty>(rng());
        r.instrument = static_cast<std::uint32_t>(rng());
        r.ts = rng();
        wire::encode_report(buf, r);
        sent.push_back(r);
    }
    CHECK_EQ(buf.size(), 1000 * wire::kReportLen);
    std::size_t off = 0;
    bool same = true;
    for (const ExecReport& want : sent) {
        ExecReport got;
        const auto d = wire::decode_report(buf.data() + off, buf.size() - off, got);
        same = same && d.status == wire::DecodeStatus::Ok && got == want;
        off += d.consumed;
    }
    CHECK(same);
    ExecReport x;
    CHECK(wire::decode_report(buf.data(), 10, x).status == wire::DecodeStatus::Incomplete);
    buf[2] = std::byte{99};  // invalid event type
    CHECK(wire::decode_report(buf.data(), buf.size(), x).status == wire::DecodeStatus::Malformed);
    Command c;  // a report is not a valid inbound command
    CHECK(wire::decode(buf.data(), buf.size(), c).status == wire::DecodeStatus::Malformed);
}

TEST(feed_arbiter_dedups_lines_and_detects_gaps) {
    net::FeedArbiter a;
    std::vector<std::uint64_t> seqs;
    auto take = [&](std::uint32_t, std::uint64_t s) { seqs.push_back(s); };
    a.on_packet(1, 3, take);  // A: 1-3
    a.on_packet(1, 3, take);  // B: 1-3 again (duplicate line)
    a.on_packet(2, 4, take);  // overlapping: 2-3 old, 4-5 new
    a.on_packet(8, 2, take);  // 6-7 lost on both lines
    a.on_packet(6, 2, take);  // arrives too late
    CHECK((seqs == std::vector<std::uint64_t>{1, 2, 3, 4, 5, 8, 9}));
    CHECK_EQ(a.stats().delivered, 7u);
    CHECK_EQ(a.stats().duplicates, 3u + 2u + 2u);
    CHECK_EQ(a.stats().gaps, 1u);
    CHECK_EQ(a.stats().missed, 2u);
    CHECK_EQ(a.expected(), 10u);
}

namespace {
net::FeedConfig feed(const char* address, std::uint16_t port) {
    net::FeedConfig f;
    f.address = address;
    f.port = port;
    return f;
}

std::vector<ExecReport> sample_reports(std::size_t n) {
    std::vector<ExecReport> v;
    for (std::size_t i = 0; i < n; ++i) {
        ExecReport r;
        r.type = (i % 9 == 4) ? EventType::Rejected : static_cast<EventType>(i % 3 == 0 ? 2 : 0);
        r.id = 1000 + i;
        r.counter_id = i;
        r.price = 245'00 + static_cast<Price>(i);
        r.qty = static_cast<Qty>(i + 1);
        r.leaves = 7;
        r.instrument = static_cast<std::uint32_t>(i % 5);
        v.push_back(r);
    }
    return v;
}

bool same_public_content(const std::vector<ExecReport>& sent, const std::vector<ExecReport>& got) {
    std::vector<ExecReport> want;
    for (const ExecReport& r : sent)
        if (net::md::is_public(r.type)) want.push_back(r);
    if (want.size() != got.size()) return false;
    for (std::size_t i = 0; i < want.size(); ++i) {
        ExecReport g = got[i];
        g.ts = 0;
        if (!(g == want[i])) return false;
    }
    return true;
}
}  // namespace

TEST(udp_feed_unicast_loopback_with_ab_lines) {
    const auto reports = sample_reports(500);
    // Two lines carrying the same stream; the receiver must deliver each message once.
    net::FeedConfig a = feed("127.0.0.1", 0), b = feed("127.0.0.1", 0);
    net::MarketDataReceiver rx({a, b});
    a.port = rx.port(0);
    b.port = rx.port(1);
    net::MarketDataPublisher pa(a), pb(b);
    std::vector<ExecReport> got;
    std::vector<std::uint64_t> seqs;
    auto on_msg = [&](std::uint64_t s, const ExecReport& r) {
        seqs.push_back(s);
        got.push_back(r);
    };
    for (std::size_t i = 0; i < reports.size(); ++i) {
        pa.publish(reports[i]);
        pb.publish(reports[i]);
        if (i % 37 == 0) {  // flush at event-loop boundaries, like the gateway does
            pa.flush();
            pb.flush();
            rx.poll(on_msg);
        }
    }
    pa.flush();
    pb.flush();
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (got.size() < pa.messages() && std::chrono::steady_clock::now() < deadline) rx.poll(on_msg);
    CHECK_EQ(pa.send_errors(), 0u);
    CHECK_EQ(got.size(), pa.messages());
    CHECK(same_public_content(reports, got));
    bool dense = true;
    for (std::size_t i = 0; i < seqs.size(); ++i) dense = dense && seqs[i] == i + 1;
    CHECK(dense);
    CHECK_EQ(rx.stats().gaps, 0u);
    // Every message came twice; give the slower line a moment, then count the copies.
    const auto settle = std::chrono::steady_clock::now() + 200ms;
    while (std::chrono::steady_clock::now() < settle) rx.poll(on_msg);
    CHECK_EQ(rx.stats().duplicates, pb.messages());
    CHECK_EQ(rx.malformed(), 0u);
}

TEST(udp_feed_multicast_loopback) {
    // Multicast needs a route for 224.0.0.0/4; some sandboxes have none. Skip, loudly.
    try {
        net::FeedConfig cfg = feed("239.192.77.7", 0);
        net::MarketDataReceiver rx({cfg});
        cfg.port = rx.port();
        net::MarketDataPublisher pub(cfg);
        const auto reports = sample_reports(100);
        for (const auto& r : reports) pub.publish(r);
        pub.flush();
        std::vector<ExecReport> got;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (got.size() < pub.messages() && std::chrono::steady_clock::now() < deadline)
            rx.poll([&](std::uint64_t, const ExecReport& r) { got.push_back(r); });
        if (got.empty()) {
            std::printf("  [skip] no multicast loopback delivery on this host\n");
            return;
        }
        CHECK(same_public_content(reports, got));
    } catch (const std::exception& e) {
        std::printf("  [skip] multicast unavailable: %s\n", e.what());
    }
}

// ============================================================ TCP order gateway

namespace {

// Synchronous stand-in for the router, so gateway rules can be tested deterministically.
struct FakeSink {
    std::vector<Command> got;
    bool full = false;
    RouteStatus route(const Command& c) {
        if (full) return RouteStatus::Backpressure;
        if (c.type != Command::Type::Session && c.instrument >= 5) return RouteStatus::UnknownInstrument;
        got.push_back(c);
        return RouteStatus::Ok;
    }
};

struct Client {
    net::Socket sock;
    std::vector<std::byte> in;
    std::vector<ExecReport> reports;
    bool closed = false;

    explicit Client(std::uint16_t port) : sock(net::tcp_connect("127.0.0.1", port)) { net::set_nonblocking(sock.get()); }
    void send(const std::vector<std::byte>& b) { CHECK(net::send_all(sock.get(), b.data(), b.size())); }
    void drain() {
        std::byte buf[4096];
        for (;;) {
            const long n = net::recv_some(sock.get(), buf, sizeof buf);
            if (n == 0) closed = true;
            if (n <= 0) break;
            in.insert(in.end(), buf, buf + n);
        }
        std::size_t off = 0;
        ExecReport r;
        while (wire::decode_report(in.data() + off, in.size() - off, r).status == wire::DecodeStatus::Ok) {
            reports.push_back(r);
            off += wire::kReportLen;
        }
        in.erase(in.begin(), in.begin() + static_cast<std::ptrdiff_t>(off));
    }
};

std::vector<std::byte> add_msg(OrderId id, std::uint32_t instrument = 0, Side side = Side::Buy) {
    std::vector<std::byte> b;
    wire::encode_add(b, id, 7, 100'00, 10, side, OrderType::Limit, instrument);
    return b;
}

template <class Gw, class Pred>
bool pump(Gw& gw, std::vector<Client*> clients, Pred done) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < deadline) {
        gw.poll(0);
        for (Client* c : clients) c->drain();
        if (done()) return true;
        std::this_thread::yield();
    }
    return false;
}

}  // namespace

TEST(gateway_session_rules) {
    FakeSink sink;
    net::OrderGateway<FakeSink> gw(sink);
    Client a(gw.port()), b(gw.port());
    CHECK(pump(gw, {&a, &b}, [&] { return gw.session_count() == 2; }));

    // A new order is forwarded with an ingress timestamp.
    a.send(add_msg(7));
    CHECK(pump(gw, {&a, &b}, [&] { return sink.got.size() == 1; }));
    CHECK_EQ(sink.got[0].id, 7u);
    CHECK(sink.got[0].ts != 0);

    // Order ids are exchange-wide: B cannot reuse A's id ...
    b.send(add_msg(7));
    CHECK(pump(gw, {&a, &b}, [&] { return b.reports.size() == 1; }));
    CHECK_EQ(b.reports[0].reason, RejectReason::DuplicateId);
    // ... nor cancel A's order.
    std::vector<std::byte> cx;
    wire::encode_cancel(cx, 7, 0);
    b.send(cx);
    CHECK(pump(gw, {&a, &b}, [&] { return b.reports.size() == 2; }));
    CHECK_EQ(b.reports[1].reason, RejectReason::UnknownOrder);
    CHECK_EQ(sink.got.size(), 1u);
    a.send(cx);  // A can
    CHECK(pump(gw, {&a, &b}, [&] { return sink.got.size() == 2; }));
    CHECK(sink.got[1].type == Command::Type::Cancel);

    // Unknown instrument is answered by the gateway.
    a.send(add_msg(8, 9));
    CHECK(pump(gw, {&a, &b}, [&] { return a.reports.size() == 1; }));
    CHECK_EQ(a.reports[0].reason, RejectReason::UnknownInstrument);

    // A fill reaches both counterparties.
    b.send(add_msg(20, 0, Side::Sell));
    CHECK(pump(gw, {&a, &b}, [&] { return sink.got.size() == 3; }));
    a.send(add_msg(21));
    CHECK(pump(gw, {&a, &b}, [&] { return sink.got.size() == 4; }));
    ExecReport fill{EventType::Trade, Side::Buy, RejectReason::None, 21, 20, 100'00, 10, 0, 0, 0, 0};
    gw.on_report(fill);
    CHECK(pump(gw, {&a, &b}, [&] { return a.reports.size() == 2 && b.reports.size() == 3; }));
    CHECK(a.reports[1].type == EventType::Trade);
    CHECK_EQ(b.reports[2].counter_id, 20u);

    // Back-pressure: input is held, nothing is lost, order is preserved.
    sink.full = true;
    std::vector<std::byte> burst;
    for (OrderId id = 100; id < 110; ++id) wire::encode_add(burst, id, 7, 100'00, 10, Side::Buy, OrderType::Limit, 0);
    a.send(burst);
    pump(gw, {&a, &b}, [&] { return gw.stats().backpressure > 3; });
    CHECK_EQ(sink.got.size(), 4u);
    sink.full = false;
    CHECK(pump(gw, {&a, &b}, [&] { return sink.got.size() == 14; }));
    bool ordered = true;
    for (std::size_t i = 4; i < 14; ++i) ordered = ordered && sink.got[i].id == 100 + (i - 4);
    CHECK(ordered);

    // Garbage closes the session.
    b.send({std::byte{'Z'}, std::byte{3}, std::byte{0}});
    CHECK(pump(gw, {&a, &b}, [&] { return b.closed; }));
    CHECK_EQ(gw.stats().malformed, 1u);
    CHECK_EQ(gw.session_count(), 1u);
    // B's live order 20 now has no session: its reports are unroutable, not misdelivered.
    gw.on_report({EventType::Cancelled, Side::Sell, RejectReason::None, 20, 0, 100'00, 10, 0, 0, 0, 0});
    CHECK_EQ(gw.stats().unroutable_reports, 1u);
}

TEST(gateway_tcp_end_to_end_into_sharded_engine) {
    // A real client over loopback TCP -> gateway -> 2 pinned-thread shards -> reports back.
    const ExchangeConfig cfg = bench_cfg(8);
    bench::NseWorkloadStats st;
    const auto cmds = bench::generate_nse_workload(30'000, 4, cfg, st);  // unique ids, owned cancels
    Rec ref;
    {
        Exchange<Rec> ex(cfg, ref);
        for (const Command& c : cmds) ex.handle(c);
    }
    std::vector<std::byte> wire_bytes;
    for (const Command& c : cmds) wire::encode(wire_bytes, c);

    ShardedExchange<4096, 16384> sx(cfg, 2);
    sx.start();
    // The client writes the whole flow at once (~2 MB of reports come back). With the 1 MB
    // default, a reader thread descheduled for a few ms is (correctly) cut off as a slow
    // consumer -- about 1 run in 40 here. This test is about correctness, so give it room.
    net::GatewayConfig gcfg;
    gcfg.tx_buffer = std::size_t{8} << 20;
    net::OrderGateway<ShardedExchange<4096, 16384>> gw(sx, gcfg);

    net::Socket sock = net::tcp_connect("127.0.0.1", gw.port());
    std::atomic<bool> sent{false}, received{false};
    std::vector<ExecReport> got;
    std::thread sender([&] {  // write while the other thread reads (no deadlock on full buffers)
        CHECK(net::send_all(sock.get(), wire_bytes.data(), wire_bytes.size()));
        sent = true;
    });
    std::thread receiver([&] {
        std::vector<std::byte> in;
        std::byte buf[65536];
        while (got.size() < ref.ev.size()) {
            const long n = net::recv_some(sock.get(), buf, sizeof buf);
            if (n <= 0) break;
            in.insert(in.end(), buf, buf + n);
            std::size_t off = 0;
            ExecReport r;
            while (wire::decode_report(in.data() + off, in.size() - off, r).status == wire::DecodeStatus::Ok) {
                got.push_back(r);
                off += wire::kReportLen;
            }
            in.erase(in.begin(), in.begin() + static_cast<std::ptrdiff_t>(off));
        }
        received = true;
    });

    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (!received && std::chrono::steady_clock::now() < deadline) {
        gw.poll(0);
        sx.poll([&](const ExecReport& r) { gw.on_report(r); });
    }
    const bool done = received.load();
    if (!done) sock.reset();  // unblock the client threads before failing
    sender.join();
    receiver.join();
    sx.stop([&](const ExecReport& r) { gw.on_report(r); });
    const auto& gs = gw.stats();
    if (!done || got.size() != ref.ev.size())
        std::printf("  gateway: closed=%llu slow=%llu malformed=%llu backpressure=%llu reports_out=%llu\n",
                    static_cast<unsigned long long>(gs.sessions_closed), static_cast<unsigned long long>(gs.slow_consumers),
                    static_cast<unsigned long long>(gs.malformed), static_cast<unsigned long long>(gs.backpressure),
                    static_cast<unsigned long long>(gs.reports_out));
    CHECK(done);
    CHECK(sent.load());
    CHECK_EQ(got.size(), ref.ev.size());
    CHECK(by_instrument(got) == by_instrument(ref.ev));
    CHECK_EQ(gw.stats().local_rejects, 0u);
    CHECK_EQ(gw.stats().unroutable_reports, 0u);
    CHECK_EQ(gw.stats().slow_consumers, 0u);
    CHECK_EQ(gw.stats().forwarded, cmds.size());
    bool stamped = std::all_of(got.begin(), got.end(), [](const ExecReport& r) { return r.ts != 0; });
    CHECK(stamped);  // gateway ingress timestamps travel through the shards and back
}
