# Meridian

**A low-latency, NSE-style stock exchange matching engine in C++20.**
It handles many instruments, price-time priority, LIMIT / MARKET / SL / SL-M orders with DAY or IOC validity, disclosed quantity, self-trade prevention, NSE market price protection, and the pre-open call auction. It also produces broker-terminal market data: 5-level depth, LTP, OHLC and VWAP. The hot path makes no heap allocations, takes no locks and makes no system calls. A pinned single-writer matching thread is fed by lock-free SPSC ring buffers.

Around that core sit the pieces a real exchange needs:
- a **write-ahead journal** with snapshots and crash recovery,
- a **multi-shard router** that spreads symbol groups across pinned matching threads,
- a **network edge**: a TCP order-entry gateway on epoll and a sequenced UDP multicast market-data feed with gap detection and A/B line arbitration.

```
Core order book          27.1 M msgs/s   36.9 ns/msg mean      2.8x a std::map-based book
NSE exchange (50 syms)   11.0 M msgs/s   p50 91 ns             every order type, stops, icebergs, MPP, STP
Wire→report round trip   p50 0.51 µs     p90 0.71 µs           threaded pipeline, paced at 1 M msgs/s
Heap allocations         0               across 2,000,000 messages, measured by an instrumented operator new
Crash recovery           kill -9 mid-session → snapshot + journal replay → identical event stream (40.3 ms recovery)
Journal                  ~30 ns/command  (mmap append, group commit; ~370x faster than per-cmd fsync) ‡
Sharding                 1 → 2 → 4 shards: ~4 → ~10.7 → 13.6+ M msgs/s from one router thread         ‡
Network edge (loopback)  1.65 M msgs/s TCP end-to-end · p50 41.2 µs order→ack RTT (@ 50k/s) · UDP A/B feed ‡
Correctness              differential fuzzing vs a reference book, brute-force auction oracle,
                         whole-exchange invariant fuzzing, ASan/UBSan/TSan, 69 tests
```
<sub>Measured on a 2-vCPU KVM cloud VM (Xeon @ 2.1 GHz), GCC 13, `-O3 -march=native`. ‡ Measured separately on an i9-14900HX laptop (Windows 11, GCC 15), unpinned; see [Systems benchmarks](#systems-benchmarks). See [Benchmarks](#benchmarks) for methodology and caveats.</sub>

> **Is this how Zerodha works?** Zerodha is a *broker*. Kite checks your funds and margin, then sends your order to NSE/BSE, and **the exchange's matching engine** does the matching. Meridian is that exchange-side engine, built to NSE's published rules. [`docs/NSE_RULES.md`](docs/NSE_RULES.md) maps every rule to its source and to the code, and lists what is simplified.

---

## See it run

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j
./build/meridian_nse_day
```

This runs a scripted trading day: pre-open order collection with an indicative price, the 9:05 cutoff for market orders, random closure, the call auction and opening price, then the normal market. In the normal market, a stop-loss **cascade**, an iceberg order, self-trade prevention and market-order protection each play out, followed by the close. Output excerpt (simulated data):

```
══ 09:08  Random closure -> 09:10 call auction: one equilibrium price = the opening price
    AUCTION TRADE RELIANCE  buy #7   sell #4     100 @ 1401.00
    ...
══ A seller hits the 1,398 bid -> LTP 1,398 fires SL #20 -> it sells down to 1,397 -> fires SL-M #21 (cascade)
    TRADE         RELIANCE  #24  x #3   SELL   500 @ 1398.00
    TRIGGERED     RELIANCE  #20  SELL   200 @ 1395.00
    TRADE         RELIANCE  #20  x #22  SELL   200 @ 1397.00
    TRIGGERED     RELIANCE  #21  SELL   100 @ MKT
    TRADE         RELIANCE  #21  x #22  SELL   100 @ 1397.00

  RELIANCE   NSE   ₹1397.00  -3.00 (-0.21%)        [NORMAL MARKET]
  ┌─────────────────────────────────┬─────────────────────────────────┐
  │ BID          ORDERS        QTY  │ OFFER        ORDERS        QTY  │
  │ 1397.00           1        100  │ 1401.00           1        100  │
  │ 1396.50           1        300  │ 1406.00           1        400  │
  │ Total                       400 │ Total                       500 │
  └─────────────────────────────────┴─────────────────────────────────┘
  Open 1401.00  High 1401.00  Low 1397.00  Prev. close 1400.00  Avg. price 1399.07
  Volume 1,400  LTQ 100  Lower circuit 1120.00  Upper circuit 1680.00  Tick 0.10
```

**Crash and recover.** `./build/meridian_recovery_demo` starts a durable exchange in a child process and trades 180,000 orders with periodic snapshots. It then kills the child with `_Exit` (no destructors, no flush, like `kill -9`) and plants a torn half-record where the next append would have gone. A fresh engine then recovers from disk, keeps trading, and is compared with an exchange that never crashed:

```
══ 3. Restart: recover from disk
   snapshot   : loaded at seq 150000
   journal    : replayed 30000 records after it; torn tail detected and wiped
   recovered  : through seq 180000 in 55.3 ms; resuming at command #180001
══ 4. Keep trading (60000 more commands) and compare with an exchange that never crashed
   execution reports : 78180 vs 78180  identical
   RELIANCE   LTP   1399.40  volume    276198  trades    7586  best bid   1399.20  = never-crashed
   ...
```

**On the network.** `./build/meridian_net demo` runs everything in one process over loopback: a TCP order gateway, a 2-shard exchange, a UDP market-data feed, a client that sends an NSE-style order flow, and a feed listener:

```
══ meridian_net demo: 2 shard(s), 16 instruments, all over loopback
   gateway  : tcp://127.0.0.1:53724
   md feed  : udp://127.0.0.1:65346 (MoldUDP64-style, A line only)

   throughput (unpaced):      200016 msgs, all acked in 0.12 s = 1.65 M msgs/s end to end, 259180 reports
   latency (paced 50k/s):     100016 msgs, all acked in 2.00 s = 0.05 M msgs/s end to end, 130455 reports
                              order->ack RTT        p50 41.2 us  p90 61.9 us  p99 295.6 us  p99.9 706.3 us

   gateway  : 2 sessions, 300032 forwarded, 0 local rejects, 389635 reports out, 0 back-pressure stalls
   md feed  : published 386401 msgs in 101941 packets; received 386401 (80993 trades), gaps 0, missed 0
```

Or run the pieces separately across terminals/machines:

```bash
./build/meridian_net server --shards 2 --wal /var/tmp/meridian --cpus 2,3 --md 239.192.0.1:30001
./build/meridian_net client --port 9000 --orders 200000 --rate 50000    # order->ack RTT percentiles
./build/meridian_net md --md 239.192.0.1:30001                          # trades + sequence-gap stats
```

<details>
<summary><b>Building on Windows (MinGW-w64 / MSYS2 without CMake)</b></summary>

```powershell
$env:PATH = "C:\msys64\ucrt64\bin;C:\msys64\usr\bin;" + $env:PATH
New-Item -ItemType Directory -Force -Path build | Out-Null

g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude examples/demo.cpp -o build/meridian_demo.exe
g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude examples/nse_trading_day.cpp -o build/meridian_nse_day.exe
g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude examples/crash_recovery.cpp -o build/meridian_recovery_demo.exe
g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude examples/net_exchange.cpp -lws2_32 -o build/meridian_net.exe
g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude -Isupport tests/test_main.cpp tests/test_nse.cpp tests/test_durability.cpp tests/test_net.cpp support/alloc_counter.cpp -lws2_32 -o build/meridian_tests.exe
g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude -Isupport bench/bench.cpp support/alloc_counter.cpp -o build/meridian_bench.exe
g++ -std=c++20 -O3 -march=native -Wall -Wextra -Wpedantic -Iinclude bench/bench_systems.cpp -o build/meridian_bench_systems.exe
```
</details>

---

## Architecture

```mermaid
flowchart LR
    CL["clients"] -- "TCP · binary orders" --> GWY
    subgraph GW["Gateway thread (core 0, busy-poll)"]
        GWY["OrderGateway<br/>epoll · decode · session checks<br/>order-id → session table"]
        RT["ShardedExchange router<br/>fan-out by instrument<br/>all-or-nothing session broadcast"]
        FI["fan-in<br/>round-robin drain"]
        MD["MarketDataPublisher<br/>sequenced packets"]
        GWY --> RT
        FI --> GWY
        FI --> MD
    end
    subgraph S0["Shard 0 (core 1, pinned)"]
        J0[("journal + snapshots")]
        E0["nse::Exchange<br/>symbols A..F"]
    end
    subgraph S1["Shard 1 (core 2, pinned)"]
        J1[("journal + snapshots")]
        E1["nse::Exchange<br/>symbols G..M"]
    end
    RT -- "SPSC · Command" --> E0
    RT -- "SPSC · Command" --> E1
    E0 -. "group commit<br/>before matching" .-> J0
    E1 -.-> J1
    E0 -- "SPSC · ExecReport" --> FI
    E1 -- "SPSC · ExecReport" --> FI
    GWY -- "TCP · execution reports" --> CL
    MD -- "UDP multicast (A/B lines)" --> SUB["market-data subscribers"]
```

Inside one shard, the matching thread runs this pipeline:

```mermaid
flowchart LR
    subgraph ME["Matching thread (pinned, busy-poll)"]
        EX["nse::Exchange<br/>sessions · validation · MPP"]
        EX --> BK["per-symbol OrderBook"]
        EX --> SL["per-symbol stop book"]
        EX --> AU["per-symbol call auction"]
        POOL[("one shared order pool<br/>+ id index for all symbols")]
        BK -.-> POOL
    end
    IN["SPSC ring · Command 56 B"] --> EX
    EX --> OUT["SPSC ring · ExecReport 56 B"]
```

Two layers:

**1. Core `OrderBook`.** This is one instrument, prices in ticks. It does price-time matching, self-trade prevention, disclosed-quantity reveal, and three remainder policies: *rest*, *cancel*, and *passivate* (NSE's market-order rule).

```
 price ladder (flat array, index = price tick)                 order-id index (open addressing)
 ┌──────┬──────┬──────┬──────┬──────┐                          ┌────┬────┬────┬────┐
 │ L100 │ L101 │ L102 │ L103 │ ...  │   ask side (same shape)   │ id │ id │    │ id │ ──▶ Order*
 └──┬───┴──────┴──┬───┴──────┴──────┘                          └────┴────┴────┴────┘
    ▼              ▼                                            O(1) cancel / modify
  [Order]⇄[Order]  [Order]    ◀── intrusive FIFO; prev/next live inside the 64-byte Order
 two-level bitmap of non-empty levels ── next best price via tzcnt/lzcnt
```

**2. `nse::Exchange`.** This holds many instruments on one matching thread. It adds tick tables, price bands, lots, the stop-loss book, the pre-open auction, the session state machine, market price protection and market data. Prices at its API are paise.

| Component | File | Why it's built this way |
|---|---|---|
| Price ladder | `order_book.hpp` | NSE price bands bound every order (±20% at most), so a tick-indexed **flat array** is exact and small, with O(1) level access and no tree. |
| Price level | `order_book.hpp` | Intrusive FIFO: no list-node allocations, O(1) unlink on cancel. |
| Best price | `level_bitmap.hpp` | Two-level bitmap, so the next non-empty level is one `tzcnt` away. |
| Orders | `memory_pool.hpp` | Pre-faulted pool with an intrusive free list. **One pool is shared by every symbol on a core** (NSE has 2,000+ symbols, and per-symbol pools would waste GBs). |
| Id index | `flat_hash_map.hpp` | Open addressing, backward-shift deletion, pluggable slot policy (see the 2x finding below). |
| Stop book | `nse/stop_book.hpp` | Same ladder + bitmap design keyed by trigger price. The lowest buy trigger and highest sell trigger are each found in O(1). |
| Call auction | `nse/call_auction.hpp` | O(n log n) equilibrium-price sweep. Storage is reserved up front and sorting is in-place, so it makes no allocations either. |
| Queues | `spsc_ring.hpp` | Lock-free SPSC with acquire/release, cache-line-isolated indices, cached opposite index and batching. |
| Wire protocol | `protocol.hpp` | Packed binary messages decoded straight into the ring slot; execution reports back to clients. |
| Runtime | `engine.hpp` | Generic pinned runner: `MatchingEngine` (one book) or `nse::ExchangeEngine` (whole exchange). Optional write-ahead journal, snapshots and recovery. |
| Journal | `journal.hpp` | Preallocated, pre-faulted, mmap'd segments of CRC-32C'd 72-byte records. An append is a `memcpy`. One `msync` per drained batch (group commit). A torn tail is detected and wiped. |
| Snapshots | `snapshot.hpp` | Taken by the matching thread between two commands (a consistent cut, no locks). Written via temp file, fsync and rename. Fingerprinted against the config; the newest few images are kept. |
| Shard router | `shard_router.hpp` | Symbol groups pinned to separate matching threads. Fan-out is one array lookup. Session broadcasts are all-or-nothing. Fan-in is round-robin. |
| Order gateway | `net/order_gateway.hpp` | TCP on epoll (WSAPoll on Windows). Back-pressure reaches the client through TCP flow control. Slow consumers are cut off. Order ids are unique exchange-wide. |
| Market data | `net/market_data.hpp` | MoldUDP64-style sequenced packets on UDP multicast. The receiver does gap detection and A/B line arbitration. |

---

## NSE features (details and sources: [`docs/NSE_RULES.md`](docs/NSE_RULES.md))

| Feature | How it behaves |
|---|---|
| Tick sizes | Follows NSE's 2025 tier table (₹0.01 below ₹250, up to ₹5 above ₹20,000). Off-tick orders are rejected. |
| Price bands | prev close ± band%, snapped inward to the tick. Orders outside are rejected. |
| SL / SL-M | Wait in a stop book. Buy fires at LTP ≥ trigger, sell at LTP ≤ trigger. The released order is time-stamped at trigger time. Cascades are handled. |
| Disclosed qty | ≥ 10% of the order. Only the slice shows in depth, and revealed slices keep the original priority. |
| Market Price Protection | Needs an LTP and trades within ±X% of LTP. The remainder is passivated as a limit (best own-side price, else LTP), or cancelled if counter orders sit beyond the band. |
| Self-trade prevention | Same client on both sides: cancel passive (default) or cancel active, chosen by the incoming order. |
| Pre-open (2026 rules) | Market+limit until 9:05, then limit-only, then random closure. Equilibrium price by max volume → min imbalance → closest to prev close. Market orders match first. Leftovers carry over with their time priority. |
| Market data | LTP, LTQ, OHLC, volume, average price, total buy/sell, 5-level depth with order counts, circuits, indicative open. |
| Close | DAY orders and pending stops expire. |

---

## Design decisions & trade-offs

**1. A profiling finding that doubled throughput.** At first the order-ID index hashed IDs with Fibonacci hashing. Per-op timing showed `add` at ~130 ns median. The index is sized for 1M orders (32 MB), and a good hash scatters *sequential* IDs across all of it, so nearly every add missed the cache. Exchange order IDs are monotonic, and most cancels hit recent orders, so mapping `slot = id & mask` keeps the live set in a small, cache-resident window. Book throughput roughly doubled. **The trade-off:** with client-chosen IDs, an attacker can pick colliding IDs. The policy is therefore a template parameter, and both policies are fuzz-tested and benchmarked.

**2. Price bands make the flat array the *right* structure, not just a fast one.** A tree is the textbook answer for an unbounded price space. NSE bounds every order to the day's band. For example, ±20% of ₹2,450 at a ₹0.10 tick is 9,801 levels (~600 KB per symbol), so direct indexing is exact and small.

**3. The exchange is layered over the core book, and the book doesn't know NSE exists.** Stop books, auctions and sessions live in `nse::Exchange`. The core book only gained generic mechanisms (STP, reveal, remainder policies, `inject`). It is fuzzed against its reference implementation and benchmarked on its own.

**4. Single writer, sharded by core.** One thread owns an exchange shard (its books, stop books, auctions and pool), so there are no locks. To scale, you add shards (symbol groups per core, `shard_router.hpp`), not threads per book.

**5. Deterministic by construction.** Integer paise, commands that drive session changes (no wall clock inside the engine), and a single writer mean that replaying the same command journal gives exactly the same events. The threaded engine is tested to produce exactly the direct exchange's event stream. The durability design rests on this property.

**6. Journal the inputs, not the state, and write ahead.** Because the engine is deterministic, the only thing that must be durable is the command sequence. The matching thread drains a batch from its ring, appends it to the journal (a `memcpy` per command into an mmap'd segment), commits once, and only then matches it. No execution report can leave for a command that isn't durable. Under `FsyncPolicy::None` "durable" means the OS page cache, which survives a process crash. Under `FsyncPolicy::Batch` it means one `msync` per batch, which also survives power loss. Snapshots bound recovery time: newest valid image, then replay the suffix. The integration test found a real bug in my first version: a snapshot taken mid-batch was labelled with the journal's last sequence number, which already counted commands not yet applied. Recovery would have silently skipped them. Images are now labelled with the last *applied* sequence number.

**7. Shard by instrument, enforce ids at the edge.** An order only ever interacts with orders in its own instrument, so partitioning symbols across shards keeps every book single-writer with nothing shared. Each shard is an unmodified `ExchangeEngine` with its own journal. What a shard *can't* do is check order-id uniqueness against other shards. The gateway sees every id, so it enforces that, and the same id → session table routes fills to both counterparties and stops one session cancelling another's orders.

More: [`docs/DESIGN.md`](docs/DESIGN.md).

---

## Benchmarks

```bash
./build/meridian_bench            # 2M messages per workload, seed 42
```

| Workload (single thread) | Throughput | Mean / p50 |
|---|---|---|
| **Core book**, sequential-id hash | **27.1 M msgs/s** | 36.9 ns |
| Core book, Fibonacci hash (untrusted ids) | 18.1 M msgs/s | 55.2 ns |
| `std::map` + `std::list` + `unordered_map` baseline | 9.5 M msgs/s | 104.9 ns |
| **NSE exchange**, 50 symbols, all order types | **11.0 M msgs/s** | p50 91 ns |

Per-message latency, core book (`rdtsc` around each call, which includes ~10 to 20 ns of timer overhead):

| op | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|
| add (limit) | 37 ns | 63 ns | 177 ns | 321 ns |
| cancel | 57 ns | 81 ns | 116 ns | 283 ns |
| modify | 51 ns | 97 ns | 149 ns | 315 ns |
| market (sweeps levels) | 126 ns | 240 ns | 355 ns | 486 ns |

**Workloads.** Both are generated by running the real engine, so cancels and modifies always hit open orders:

- **Core:** random-walk mid, passive orders clustered near the touch, 30% cancels, 15% modifies, plus aggressive, IOC and market orders. It generates ~470k trades.
- **NSE:** 50 instruments spread across the tick tiers, limit orders (5% icebergs), aggressive, IOC, market, SL/SL-M, cancels and modifies. It generates ~540k trades and ~38k stop triggers.

Full output: [`docs/benchmark_results.txt`](docs/benchmark_results.txt).

**Caveats, stated plainly.**

1. **Tail latency.** The benchmark first measures the VM's noise floor: an *idle* spin loop gets frozen for >10 µs about 1,300 times a second, with worst stalls in the milliseconds. So p99.99 values and the threaded round trip's p99 measure the hypervisor, not the engine. On isolated bare-metal cores (`isolcpus`, `nohz_full`) the tail should collapse toward p99.9.
2. **Threaded vs single-thread throughput.** On this 2-vCPU VM, the threaded pipeline (13.7 M core / 5.7 M exchange msgs/s) is *slower* than single-threaded replay. The gateway decodes, timestamps every message (a 30 ns clock read here) and drains reports, and every message and report crosses cores. I haven't profiled which of these dominates. Threading buys isolation of the matcher from I/O, not raw throughput.

### Systems benchmarks

```bash
./build/meridian_bench_systems          # journal, durable engine, snapshot/recovery, shard scaling
```

These were measured on a different machine: an i9-14900HX laptop (8 P-cores + 16 E-cores), Windows 11, MinGW GCC 15. Threads were not pinned and the journal sat on the system SSD with antivirus on. Treat them as relative costs, not as absolute numbers. Full output: [`docs/systems_benchmark_results.txt`](docs/systems_benchmark_results.txt).

| What | Result |
|---|---|
| Journal append + commit, `FsyncPolicy::None` | ~30 ns/command (34 M/s) |
| Journal, `FsyncPolicy::Batch`, 256 commands per flush | 18 µs/command. Each flush costs ~4.5 ms on this SSD. |
| Same, 1 command per flush (no group commit) | 6.7 ms/command, so group commit is worth ~370x here |
| Threaded engine, 50 symbols: no journal → journal (`None`) | 3.5 to 4.2 → 3.0 to 3.6 M msgs/s (~15 to 20% cost) |
| Snapshot of 3,861 open orders (0.14 MB) | 0.4 to 1.0 ms matching-thread pause; load 0.35 ms |
| Journal replay (recovery without a snapshot) | 3.9 to 4.6 M commands/s |
| 1 / 2 / 4 / 8 shards, one router thread, 32 symbols | 3.4 to 4.5 / 7.6 to 10.7 / 12.9 to 21.2 / 12.0 to 37.1 M msgs/s |
| TCP gateway + 2 shards + UDP feed over loopback (`meridian_net demo`) | 1.65 M msgs/s unpaced · p50 41.2 µs / p90 61.9 µs RTT (@ 50k/s) · 0 UDP gaps |

What the numbers say:
- **`FsyncPolicy::Batch` is only as fast as the device's flush.** Here that's ~4.5 ms, about 55k commands/s with 256 per batch. A batch grows when the engine falls behind, so this policy self-tunes toward bigger batches under load. On a server NVMe with power-loss protection a flush is tens of µs. Real exchanges usually make a command durable by *replicating* it to a standby before acking, rather than fsyncing (see DESIGN.md §9).
- **Shards scale superlinearly from 1 to 2.** Each matching thread's share of books and order index fits better in its own core's cache. Past 4 shards the single router thread is the ceiling. It decodes nothing here, but it routes every command and drains every report. The 8-shard spread is the scheduler putting unpinned threads on P- or E-cores; pin with `--cpus` on Linux.

---

## Correctness

```bash
./build/meridian_tests     # 69 tests
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DMERIDIAN_SANITIZE=address,undefined && cmake --build build-asan && ./build-asan/meridian_tests
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DMERIDIAN_SANITIZE=thread            && cmake --build build-tsan && ./build-tsan/meridian_tests
```

- **Differential fuzzing of the core book.** `support/reference_book.hpp` is a naive `std::map` book with identical semantics, including STP, iceberg reveal and passivation. 1.8M random operations, plus another 600k exercising STP, icebergs and passivation, must produce **byte-identical event streams**. The fuzzer also asserts that each feature actually fired during the run.
- **Auction oracle.** 400 random pre-open books are checked against a brute-force equilibrium-price search.
- **Whole-exchange fuzzing.** Three full random trading days (pre-open → auction → 200k continuous messages → close) across 3 instruments in different tick tiers. Invariants: the book is never crossed, every trade is on-tick and inside the band, every order is gone after close, and **zero heap allocations for the whole day**.
- **Threaded equivalence.** Commands are encoded to the binary wire format, decoded on the gateway thread and matched on the pinned engine thread, and must produce the same events as the direct exchange.
- **Bug detection is tested too.** Planting a one-line bug in time priority or in the auction tie-break makes the fuzzers fail.
- **Snapshots are exact.** The exchange is cut at six points of a random trading day: both pre-open phases, frozen, after the auction, mid-continuous and post-close. Each image is loaded into a fresh exchange. `save(load(image))` must equal the image byte for byte, and both exchanges must then emit identical events for the rest of the day.
- **Crash recovery is differential.** A durable threaded engine journals 30,000 commands and snapshots twice, then "crashes" with a torn record planted after the last good one. The recovered engine's events for the next 25,000 commands must equal those of an exchange that never crashed. The test repeats with the newest image corrupted, so recovery must fall back to the older one and replay more.
- **Journal edge cases.** Records survive segment rolls. A torn tail is wiped, so stale later records can't resurface after new appends. A break in the middle of the log discards later segments. A gap that no snapshot covers is refused.
- **Sharding is differential.** A full random day (pre-open, auction, continuous, close) runs through 1, 2 and 3 shards. Each instrument's event stream must equal the single-engine stream.
- **The network path is end to end.** A real TCP client sends 30,000 orders through the gateway into 2 threaded shards. Every report must come back, routed to the right session and identical per instrument to the direct exchange. Gateway rules are tested deterministically: duplicate ids, cross-session cancels, back-pressure without loss, malformed input and fills to both counterparties. The UDP feed is tested over loopback with A/B lines; the arbiter is tested for duplicates, gaps and late packets.
- **Scenario tests** cover every NSE rule (validation, stops, cascades, MPP cases, STP, DQ, pre-open phases, auction tie-breaks, market data, close).
- **CI.** GCC and Clang Release, ASan+UBSan and TSan run on every push.

---

## Layout

```
include/meridian/
  types.hpp  events.hpp      vocabulary types, ExecReport, reason codes
  memory_pool.hpp            fixed-capacity pool, intrusive free list, pre-faulted
  flat_hash_map.hpp          open-addressing id index, pluggable slot policy
  level_bitmap.hpp           two-level occupancy bitmap
  order_book.hpp             core matching engine (+ STP, disclosed qty, remainder policies)
  spsc_ring.hpp              lock-free SPSC ring
  protocol.hpp               binary wire format + zero-copy decoder, execution-report encoding
  engine.hpp                 pinned single-writer runtime, group commit, snapshots, recovery
  crc32c.hpp                 CRC-32C (SSE4.2 instruction or table)
  io/mapped_file.hpp         mmap / msync, atomic write-rename (POSIX + Win32)
  journal.hpp                segmented write-ahead log
  snapshot.hpp               snapshot file format, serialisation helpers
  shard_router.hpp           multi-shard exchange: fan-out router, fan-in, LPT balancing
  net/socket.hpp             sockets + epoll / poll / WSAPoll
  net/order_gateway.hpp      TCP order-entry gateway
  net/market_data.hpp        UDP multicast feed: publisher, receiver, A/B arbiter
  nse/instrument.hpp         tick table, price bands, lots
  nse/stop_book.hpp          SL / SL-M book
  nse/call_auction.hpp       pre-open call auction
  nse/exchange.hpp           multi-instrument exchange, sessions, MPP, market data, save/load
support/                     reference book (oracle + baseline), allocation counter
tests/                       test_main.cpp (core), test_nse.cpp (exchange), test_durability.cpp, test_net.cpp
bench/                       workload generators, bench.cpp (matching), bench_systems.cpp (WAL, shards)
examples/                    demo.cpp, nse_trading_day.cpp, crash_recovery.cpp, net_exchange.cpp
docs/                        NSE_RULES.md, DESIGN.md, INTERVIEW_GUIDE.md, benchmark results
```

The library is header-only. It needs a C++20 compiler (GCC ≥ 11 or Clang ≥ 14). Linux is the production target: core pinning, epoll and `posix_fallocate` are Linux-only. It also builds and passes its tests on Windows (MinGW-w64), using file mappings for the journal and WSAPoll for the gateway.

## Not in scope (see NSE_RULES.md for the full list)
Broker features (margin/RMS, holdings, AMO, GTT), F&O contracts, closing auction, limit price protection, circuit breakers and halts, clearing and settlement. On the systems side: replication to a hot standby, a retransmission/snapshot service for the market-data feed, cancel-on-disconnect, session logon and authentication, and kernel-bypass or io_uring networking. The gateway uses plain epoll. DESIGN.md §12 explains where each of these would plug in.

## License
MIT
