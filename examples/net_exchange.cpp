// meridian_net -- the exchange on a real network.
//
//   meridian_net demo   [--orders N] [--shards S]      server + TCP client + feed listener in one
//                                                  process over loopback (default mode)
//   meridian_net server [--port 9000] [--shards 2] [--md 239.192.0.1:30001] [--wal DIR] [--fsync]
//                   [--cpus 2,3] [--snapshot-every N]
//   meridian_net client [--host 127.0.0.1] [--port 9000] [--orders 200000] [--rate MSGS_PER_SEC]
//   meridian_net md     [--md 239.192.0.1:30001]
//
// Server:   TCP order gateway (epoll) -> ShardedExchange (pinned matching threads, optional
//           WAL + snapshots per shard) -> execution reports back over TCP + every public
//           event on a UDP multicast market-data feed.
// Client:   sends an NSE-style order flow, measures order -> ack round-trip times.
// md:       joins the feed, prints trades and sequence-gap statistics.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "../bench/nse_workload.hpp"
#include "meridian/net/market_data.hpp"
#include "meridian/net/order_gateway.hpp"
#include "meridian/shard_router.hpp"

using namespace meridian;
using namespace meridian::nse;
using Clock = std::chrono::steady_clock;

namespace {

using Sharded = ShardedExchange<1u << 16, 1u << 17>;
std::atomic<bool> g_stop{false};

struct Args {
    std::string mode = "demo";
    std::string host = "127.0.0.1";
    std::uint16_t port = 9000;
    std::uint32_t shards = 2;
    std::string md = "239.192.0.1:30001";
    std::string wal;
    bool fsync = false;
    std::vector<int> cpus;
    std::size_t orders = 200'000;
    double rate = 0;
    std::size_t snapshot_every = 0;
};

Args parse(int argc, char** argv) {
    Args a;
    int i = 1;
    if (argc > 1 && argv[1][0] != '-') a.mode = argv[i++];
    for (; i < argc; ++i) {
        const std::string k = argv[i];
        auto val = [&]() -> std::string {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "missing value for %s\n", k.c_str());
                std::exit(2);
            }
            return argv[++i];
        };
        if (k == "--host") a.host = val();
        else if (k == "--port") a.port = static_cast<std::uint16_t>(std::stoi(val()));
        else if (k == "--shards") a.shards = static_cast<std::uint32_t>(std::stoul(val()));
        else if (k == "--md") a.md = val();
        else if (k == "--wal") a.wal = val();
        else if (k == "--fsync") a.fsync = true;
        else if (k == "--orders") a.orders = std::stoul(val());
        else if (k == "--rate") a.rate = std::stod(val());
        else if (k == "--snapshot-every") a.snapshot_every = std::stoul(val());
        else if (k == "--cpus") {
            std::string s = val();
            for (std::size_t p = 0; p < s.size();) {
                const std::size_t q = s.find(',', p);
                a.cpus.push_back(std::stoi(s.substr(p, q - p)));
                p = q == std::string::npos ? s.size() : q + 1;
            }
        } else {
            std::fprintf(stderr, "unknown option %s\n", k.c_str());
            std::exit(2);
        }
    }
    return a;
}

net::FeedConfig feed_cfg(const std::string& addr_port) {
    net::FeedConfig f;
    const std::size_t c = addr_port.rfind(':');
    f.address = addr_port.substr(0, c);
    f.port = static_cast<std::uint16_t>(std::stoi(addr_port.substr(c + 1)));
    return f;
}

// The server and its clients agree on the instrument list (a real exchange publishes it
// as reference data at start of day).
ExchangeConfig exchange_config() {
    ExchangeConfig cfg = bench::nse_bench_config(16);
    cfg.max_orders = 1u << 20;
    cfg.max_stop_orders = 1u << 16;
    return cfg;
}

std::uint64_t pct(std::vector<std::uint64_t>& v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    return v[static_cast<std::size_t>(p * static_cast<double>(v.size() - 1))];
}

// ------------------------------------------------------------------ server
struct Server {
    Sharded sx;
    net::OrderGateway<Sharded> gw;
    std::unique_ptr<net::MarketDataPublisher> md;
    std::size_t snapshot_every;
    std::uint64_t last_snapshot_at = 0;

    Server(const ExchangeConfig& cfg, const Args& a, const net::GatewayConfig& g, std::optional<net::FeedConfig> feed)
        : sx(cfg, a.shards), gw(sx, g), snapshot_every(a.snapshot_every) {
        if (!a.wal.empty()) {
            const auto reps = sx.enable_durability({a.wal, a.fsync ? FsyncPolicy::Batch : FsyncPolicy::None,
                                                    std::size_t{1} << 20, 2});
            for (std::size_t s = 0; s < reps.size(); ++s)
                std::printf("   shard %zu: %s, replayed %llu journal records in %.1f ms\n", s,
                            reps[s].snapshot_loaded ? "snapshot loaded" : "no snapshot",
                            static_cast<unsigned long long>(reps[s].replayed), static_cast<double>(reps[s].elapsed_ns) / 1e6);
        }
        if (feed) md = std::make_unique<net::MarketDataPublisher>(*feed);
        sx.start(a.cpus);
    }

    // One iteration of the gateway thread's busy loop.
    void step() {
        gw.poll(0);
        sx.poll([&](const ExecReport& r) {
            gw.on_report(r);
            if (md) md->publish(r);
        });
        if (md) md->flush();
        if (snapshot_every && gw.stats().forwarded - last_snapshot_at >= snapshot_every &&
            sx.snapshot() == RouteStatus::Ok)
            last_snapshot_at = gw.stats().forwarded;
    }

    void shutdown() {
        sx.stop([&](const ExecReport& r) {
            gw.on_report(r);
            if (md) md->publish(r);
        });
        if (md) md->flush();
        for (int i = 0; i < 50; ++i) gw.poll(0);  // flush the last reports to clients
    }
};

// ------------------------------------------------------------------ client
struct ClientResult {
    std::size_t messages = 0, reports = 0;
    double seconds = 0;
    std::vector<std::uint64_t> rtt_ns;  // order sent -> its Accepted/Rejected received
};

// Sends cmds (ids offset by id_base), then one invalid order per instrument as an
// end marker: each shard rejects its marker only after everything sent before it, so
// once every marker is back, every report is back.
ClientResult run_client(const std::string& host, std::uint16_t port, std::vector<Command> cmds, std::size_t instruments,
                        double rate, OrderId id_base) {
    OrderId max_local = 0;
    for (Command& c : cmds) {
        if (c.type == Command::Type::Session) continue;
        max_local = std::max(max_local, c.id);
        c.id += id_base;
    }
    for (std::uint32_t i = 0; i < instruments; ++i) {
        Command m{};
        m.type = Command::Type::Add;
        m.instrument = i;
        m.id = id_base + max_local + 1 + i;
        m.price = 1;
        m.qty = 0;  // -> Rejected(InvalidQty) by the owning shard
        cmds.push_back(m);
    }
    const OrderId first_marker = id_base + max_local + 1;
    std::vector<std::atomic<std::uint64_t>> sent_at(max_local + instruments + 1);

    net::Socket sock = net::tcp_connect(host.c_str(), port);
    ClientResult res;
    std::atomic<bool> recv_done{false};
    std::thread receiver([&] {
        std::vector<std::byte> in;
        std::byte buf[1 << 16];
        std::size_t markers = 0;
        while (markers < instruments) {
            const long n = net::recv_some(sock.get(), buf, sizeof buf);
            if (n <= 0) break;
            const std::uint64_t now = now_ns();
            in.insert(in.end(), buf, buf + n);
            std::size_t off = 0;
            ExecReport r;
            while (wire::decode_report(in.data() + off, in.size() - off, r).status == wire::DecodeStatus::Ok) {
                off += wire::kReportLen;
                ++res.reports;
                if (r.id >= first_marker && r.type == EventType::Rejected) ++markers;
                if ((r.type == EventType::Accepted || r.type == EventType::Rejected) && r.id > id_base &&
                    r.id - id_base < sent_at.size()) {
                    const std::uint64_t t = sent_at[r.id - id_base].exchange(0);
                    if (t) res.rtt_ns.push_back(now - t);
                }
            }
            in.erase(in.begin(), in.begin() + static_cast<std::ptrdiff_t>(off));
        }
        recv_done = true;
    });

    const auto t0 = Clock::now();
    std::vector<std::byte> msg;
    std::vector<std::byte> chunk;
    const auto interval = rate > 0 ? std::chrono::nanoseconds(static_cast<long long>(1e9 / rate)) : std::chrono::nanoseconds(0);
    auto next = Clock::now();
    for (const Command& c : cmds) {
        msg.clear();
        wire::encode(msg, c);
        if (rate > 0) {
            while (Clock::now() < next) {
            }
            next += interval;
            if (c.type == Command::Type::Add) sent_at[c.id - id_base].store(now_ns());
            if (!net::send_all(sock.get(), msg.data(), msg.size())) break;
        } else {
            if (c.type == Command::Type::Add) sent_at[c.id - id_base].store(now_ns());
            chunk.insert(chunk.end(), msg.begin(), msg.end());
            if (chunk.size() >= 16 * 1024) {
                if (!net::send_all(sock.get(), chunk.data(), chunk.size())) break;
                chunk.clear();
            }
        }
        ++res.messages;
    }
    if (!chunk.empty()) net::send_all(sock.get(), chunk.data(), chunk.size());
    receiver.join();
    res.seconds = std::chrono::duration<double>(Clock::now() - t0).count();
    return res;
}

// `paced`: orders were spaced out, so ack times are round-trip latency. Unpaced, the whole
// flow is written at once and ack times measure queueing behind the burst, not latency.
void print_client(const char* label, ClientResult& r, bool paced) {
    std::printf("   %-26s %zu msgs, all acked in %.2f s = %.2f M msgs/s end to end, %zu reports\n", label, r.messages,
                r.seconds, static_cast<double>(r.messages) / r.seconds / 1e6, r.reports);
    std::printf("   %-26s %s p50 %.1f us  p90 %.1f us  p99 %.1f us  p99.9 %.1f us  (%zu samples)\n", "",
                paced ? "order->ack RTT       " : "ack time behind burst",
                static_cast<double>(pct(r.rtt_ns, 0.50)) / 1e3, static_cast<double>(pct(r.rtt_ns, 0.90)) / 1e3,
                static_cast<double>(pct(r.rtt_ns, 0.99)) / 1e3, static_cast<double>(pct(r.rtt_ns, 0.999)) / 1e3,
                r.rtt_ns.size());
}

std::vector<Command> client_flow(std::size_t n, std::uint64_t seed) {
    bench::NseWorkloadStats st;
    return bench::generate_nse_workload(n, seed, exchange_config(), st);
}

// ------------------------------------------------------------------ modes
int mode_demo(const Args& a) {
    const ExchangeConfig cfg = exchange_config();
    std::printf("══ meridian_net demo: %u shard(s), %zu instruments, all over loopback\n", a.shards, cfg.instruments.size());
    net::FeedConfig feed;  // unicast loopback, so the demo also works where multicast isn't routed
    feed.address = "127.0.0.1";
    feed.port = 0;
    net::MarketDataReceiver rx({feed});
    feed.port = rx.port();
    net::GatewayConfig g;
    g.port = 0;
    // The demo client writes its whole flow in one burst, so up to ~14 MB of reports can be
    // queued for it; the 1 MB default would (correctly) cut it off as a slow consumer.
    g.tx_buffer = std::size_t{32} << 20;
    Server srv(cfg, a, g, feed);
    std::printf("   gateway  : tcp://127.0.0.1:%u\n   md feed  : udp://127.0.0.1:%u (MoldUDP64-style, A line only)\n\n",
                srv.gw.port(), feed.port);

    std::uint64_t md_msgs = 0, md_trades = 0;
    auto run_phase = [&](const char* label, std::size_t n, double rate, std::uint64_t seed, OrderId base) {
        std::atomic<bool> done{false};
        ClientResult res;
        std::thread client([&] {
            res = run_client("127.0.0.1", srv.gw.port(), client_flow(n, seed), cfg.instruments.size(), rate, base);
            done = true;
        });
        while (!done) {
            srv.step();
            rx.poll([&](std::uint64_t, const ExecReport& r) {
                ++md_msgs;
                md_trades += r.type == EventType::Trade;
            });
        }
        client.join();
        print_client(label, res, rate > 0);
    };
    run_phase("throughput (unpaced):", a.orders, 0, 7, OrderId{1} << 40);
    run_phase("latency (paced 50k/s):", std::min<std::size_t>(a.orders, 100'000), 50'000, 8, OrderId{2} << 40);

    srv.shutdown();
    const auto settle = Clock::now() + std::chrono::milliseconds(300);
    while (Clock::now() < settle)
        rx.poll([&](std::uint64_t, const ExecReport& r) {
            ++md_msgs;
            md_trades += r.type == EventType::Trade;
        });
    const auto& gs = srv.gw.stats();
    std::printf("\n   gateway  : %llu sessions, %llu forwarded, %llu local rejects, %llu reports out, %llu back-pressure stalls\n",
                static_cast<unsigned long long>(gs.sessions_opened), static_cast<unsigned long long>(gs.forwarded),
                static_cast<unsigned long long>(gs.local_rejects), static_cast<unsigned long long>(gs.reports_out),
                static_cast<unsigned long long>(gs.backpressure));
    std::printf("   md feed  : published %llu msgs in %llu packets; received %llu (%llu trades), gaps %llu, missed %llu\n",
                static_cast<unsigned long long>(srv.md->messages()), static_cast<unsigned long long>(srv.md->packets()),
                static_cast<unsigned long long>(md_msgs), static_cast<unsigned long long>(md_trades),
                static_cast<unsigned long long>(rx.stats().gaps), static_cast<unsigned long long>(rx.stats().missed));
    std::printf("   (loopback numbers include two kernel TCP stacks and the client on the same machine)\n");
    return 0;
}

int mode_server(const Args& a) {
    std::signal(SIGINT, [](int) { g_stop = true; });
    std::signal(SIGTERM, [](int) { g_stop = true; });
    const ExchangeConfig cfg = exchange_config();
    net::GatewayConfig g;
    g.bind_ip = "0.0.0.0";
    g.port = a.port;
    std::optional<net::FeedConfig> feed;
    if (a.md != "none") feed = feed_cfg(a.md);
    std::printf("══ meridian_net server: %u shard(s), %zu instruments%s\n", a.shards, cfg.instruments.size(),
                a.wal.empty() ? "" : (", journal in " + a.wal).c_str());
    Server srv(cfg, a, g, feed);
    std::printf("   orders on tcp://0.0.0.0:%u, market data on udp://%s   (Ctrl-C to stop)\n", srv.gw.port(), a.md.c_str());
    auto last = Clock::now();
    std::uint64_t last_fwd = 0;
    while (!g_stop) {
        srv.step();
        if (Clock::now() - last >= std::chrono::seconds(1)) {
            const auto& s = srv.gw.stats();
            std::printf("   %llu sessions | %llu msgs/s | %llu forwarded | %llu reports | %llu md msgs\n",
                        static_cast<unsigned long long>(srv.gw.session_count()),
                        static_cast<unsigned long long>(s.forwarded - last_fwd), static_cast<unsigned long long>(s.forwarded),
                        static_cast<unsigned long long>(s.reports_out),
                        static_cast<unsigned long long>(srv.md ? srv.md->messages() : 0));
            last_fwd = s.forwarded;
            last = Clock::now();
        }
    }
    std::printf("   stopping...\n");
    srv.shutdown();
    return 0;
}

int mode_client(const Args& a) {
    const ExchangeConfig cfg = exchange_config();
    std::mt19937_64 rng(std::random_device{}());
    const OrderId base = (1 + rng() % 1'000'000) << 32;  // fresh ids: the gateway rejects reuse within a day
    std::printf("══ meridian_net client -> %s:%u, %zu orders%s\n", a.host.c_str(), a.port, a.orders,
                a.rate > 0 ? (" paced at " + std::to_string(static_cast<long>(a.rate)) + "/s").c_str() : " unpaced");
    ClientResult r = run_client(a.host, a.port, client_flow(a.orders, rng()), cfg.instruments.size(), a.rate, base);
    print_client("result:", r, a.rate > 0);
    return 0;
}

int mode_md(const Args& a) {
    std::signal(SIGINT, [](int) { g_stop = true; });
    const ExchangeConfig cfg = exchange_config();
    net::MarketDataReceiver rx({feed_cfg(a.md)});
    std::printf("══ meridian_net md: listening on udp://%s   (Ctrl-C to stop)\n", a.md.c_str());
    std::vector<ExecReport> last_trade(cfg.instruments.size());
    std::uint64_t msgs = 0, trades = 0;
    auto last = Clock::now();
    while (!g_stop) {
        rx.poll([&](std::uint64_t, const ExecReport& r) {
            ++msgs;
            if (r.type == EventType::Trade || r.type == EventType::AuctionTrade) {
                ++trades;
                if (r.instrument < last_trade.size()) last_trade[r.instrument] = r;
            }
        });
        if (Clock::now() - last >= std::chrono::seconds(1)) {
            std::printf("   %llu msgs, %llu trades, gaps %llu (missed %llu), dups %llu\n",
                        static_cast<unsigned long long>(msgs), static_cast<unsigned long long>(trades),
                        static_cast<unsigned long long>(rx.stats().gaps), static_cast<unsigned long long>(rx.stats().missed),
                        static_cast<unsigned long long>(rx.stats().duplicates));
            for (std::size_t i = 0; i < 4 && i < last_trade.size(); ++i)
                if (last_trade[i].qty)
                    std::printf("      %-6s last %s x %u\n", cfg.instruments[i].symbol.c_str(),
                                format_rupees(last_trade[i].price).c_str(), last_trade[i].qty);
            last = Clock::now();
        }
    }
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    const Args a = parse(argc, argv);
    try {
        if (a.mode == "demo") return mode_demo(a);
        if (a.mode == "server") return mode_server(a);
        if (a.mode == "client") return mode_client(a);
        if (a.mode == "md") return mode_md(a);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    std::fprintf(stderr, "usage: meridian_net [demo|server|client|md] [options]  (see the top of net_exchange.cpp)\n");
    return 2;
}
