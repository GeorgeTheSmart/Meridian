# Meridian design notes

## 1. The life of an order

1. **Ingress (gateway thread).** Bytes arrive in a buffer. `wire::decode` reads the 2-byte header, checks the declared length against the message type, and `memcpy`-loads each field directly into a `Command` that *is already the ring slot* (`SpscRing::try_push_with`). Nothing is copied into a temporary first. If decoding fails, the slot is never published.
2. **Hand-off.** The producer writes the slot, then `tail_.store(t+1, release)`. The matching thread's `tail_.load(acquire)` guarantees it sees the fully written slot. In steady state each side reads its *cached* copy of the other side's index and touches the shared atomic only when the ring looks full or empty.
3. **Matching (pinned thread).** `drain()` processes up to 256 commands and then publishes `head_` once. That's one cache-line transfer per batch, not one per message.
4. **Book.** For `add`, the book validates the order (an id lookup in the index), emits `Accepted`, then calls `match<Side>()`, which walks the opposite side from the touch:
   - The level is `levels[best]`, an O(1) array access.
   - Fills come off `level.head` (FIFO). Fully filled makers are unlinked (O(1)), erased from the index (backward shift) and returned to the pool (free-list push).
   - When a level empties, its bitmap bit is cleared and `best = bitmap.next(best)` (asks) or `prev` (bids).
   - Any remainder rests (pool pop, tail push, bitmap set, index insert) or is cancelled for Market/IOC.
5. **Egress.** Each event is a 56-byte POD pushed into the outbound ring, stamped with the command's ingress timestamp so the gateway can measure the round trip.

## 2. Memory layout choices

| Structure | Size | Note |
|---|---|---|
| `Order` | 64 B, `alignas(64)` | One node is one cache line. Updating a maker during a fill touches exactly one line, and nodes never straddle two. |
| `PriceLevel` | 32 B | Two levels per cache line. Levels near the touch stay hot. |
| `Command` | 56 B | Ring slot for inbound messages. |
| `JournalRecord` | 72 B | `{seq, crc, size, Command}` in an mmap'd journal segment. |
| `ExecReport` | 56 B | Ring slot for outbound events. |
| Index entry | 16 B | `{u64 key, Order*}` with load factor ≤ 0.5 and 4 entries per line. |

`ObjectPool` threads its free list through every slot at construction. That write also pre-faults every page, so the runtime never takes a minor page fault on a fresh node. The free list is LIFO, so a node freed by a cancel is the next one reused, and it's still in L1.

## 3. Why the order-ID hash policy matters (the 2x finding)

The index is sized for the configured maximum of 1M resting orders, so the table is 2M entries × 16 B = 32 MB. That is larger than L2 and competes for L3.

- **Fibonacci hashing** `(id * 2^64/φ) >> shift` is an excellent general-purpose hash. It deliberately sends consecutive IDs to unrelated slots, so every new order lands on a cold cache line. Median `add` is ~130 ns.
- **Identity** `id & mask` sends consecutive IDs to consecutive slots. Because exchange IDs are monotonic and the resting population is dominated by recent orders, the live entries form a narrow window that slides through the table. That window is a few hundred KB, so it stays cache-resident. Median `add` is ~37 ns, and overall throughput goes from 18.1 to 27.1 M msgs/s on the current benchmark.

Linear probing on identity-hashed sequential keys essentially never collides, because two live IDs collide only if they differ by a multiple of the capacity (2M).

**The risk:** if IDs are client-supplied, a malicious client can submit `k * capacity` IDs that all hash to the same slot, which turns probing into O(n). The production answer is that the exchange assigns order IDs itself, and clients refer to their orders by a client order id that's mapped once at the gateway. When that isn't possible, use `OrderBook<Listener, FibonacciHash>`.

## 4. Backward-shift deletion

With linear probing, deleting an entry by simply emptying its slot would break lookups for later keys in the same probe run. The usual fix is tombstones, but an order book inserts and deletes millions of keys, so tombstones accumulate and probe lengths grow until the table is rebuilt (a latency spike). Backward shift instead walks forward from the hole. Each subsequent entry whose home slot is *not* cyclically within `(hole, j]` is moved back into the hole. The run stays compact forever, and the table never needs a rebuild.

## 5. Two-level bitmap

With 200k ticks, the leaf level is 3,125 words and the summary level is 49 words. `next(i)`:
1. Mask the current leaf word above `i`. If it's non-zero, answer with `tzcnt`.
2. Otherwise mask the summary word above `i`'s word. If it's non-zero, `tzcnt` gives the leaf word, and another `tzcnt` gives the bit.
3. Otherwise scan summary words (each covers 4,096 ticks).

In the common case, where the next level is close, this costs 1 to 2 word reads. In the worst case (a book that's empty for 100k ticks) it's ~25 summary words, instead of 100k level reads in a naive scan.

## 6. Threading and memory ordering

```
producer (gateway)                       consumer (matcher)
  t = tail_.load(relaxed)                  h = head_.load(relaxed)
  if t - cached_head_ == N:                if h == cached_tail_:
     cached_head_ = head_.load(acquire)       cached_tail_ = tail_.load(acquire)
  buf_[t & mask] = item                    item = buf_[h & mask]   (×batch)
  tail_.store(t+1, release)  ───────────▶  head_.store(h+n, release) ──▶ (producer's acquire)
```

- The release store of `tail_` happens-before the acquire load that observes it, so the slot contents are visible. The same holds for `head_` in the other direction, which guarantees the producer never overwrites a slot that's still being read.
- `relaxed` is enough for a thread reading *its own* index.
- `tail_` + `cached_head_` live on the producer's cache line, and `head_` + `cached_tail_` on the consumer's. The slot array starts on a third line. No two cores write to the same line except through the deliberate hand-off.
- TSan runs the two-thread tests in CI.

## 7. The NSE exchange layer

`nse::Exchange` wraps one `OrderBook` per instrument and adds the rules in [`NSE_RULES.md`](NSE_RULES.md).

- **Two price spaces.** The API speaks paise, and books speak tick indices (`paise / tick`). A per-instrument `Tap` listener sits between the book and the outside world. It multiplies prices back to paise, tags the instrument id, and updates the market statistics (LTP, OHLC, volume, turnover) on every trade. The core book never learns about rupees or ticks.
- **Shared stores.** Every book on the shard uses one `OrderStore` (pool + id index). `Order::book_id` stops a cancel routed to the wrong instrument from touching another book's order. Stops and pre-open orders have their own shared stores. Duplicate detection checks all three, so order IDs are unique exchange-wide.
- **Generic hooks in the core.** The NSE behaviours that must happen *inside* matching were added to the core as generic mechanisms:
  - self-trade prevention (compare the maker's client id to the taker's)
  - disclosed-quantity reveal (`hidden`/`disclosed` on `Order`; the slice is refilled in place at the head of the queue)
  - remainder policies (`Rest` / `Cancel` / `Passivate`)
  - `inject()` (match without a new `Accepted` event, used for triggered stops and auction carry-forward)

  Everything else (stop books, auctions, sessions, validation) stays outside the book.
- **Stop triggering.** This runs after every command in the continuous session. Prices move monotonically within one aggressive sweep, so checking the LTP after the command catches every trigger the sweep crossed. The loop repeats until no stop fires, which handles cascades. Buy stops are checked before sell stops, re-evaluated after every release.
- **Opening auction.** The equilibrium-price sweep is O(n log n): sort the limit buys, limit sells and candidate prices, then sweep the candidates in ascending order, keeping a running "buys below P" and "sells at or below P". Matching sorts each side as `[market by time] ++ [limit by price, time]` and pairs the two queues. That reproduces NSE's market-vs-market, then market-vs-limit, then limit-vs-limit sequence. Leftovers are injected into the continuous book in original time order. The book can't be crossed afterwards: if a buy ≥ EP and a sell ≤ EP were both left over, more volume could have traded, so EP wasn't optimal. `inject()` would match them anyway, and the whole-exchange fuzz test asserts the book is never crossed.

## 8. Durability: write-ahead journal, snapshots, crash recovery

### What has to be durable

The engine is a deterministic state machine. The same `Command` sequence always produces the same books and the same `ExecReport`s: integer prices, sessions driven by commands rather than a clock, one writer. So the only thing that must survive a crash is the **input sequence**. State is a cache of it. Recovery is `state = load(newest snapshot); for cmd in journal after it: apply(cmd)`.

### The journal (`journal.hpp`)

```
dir/wal-00000000000000000001.log   ← segment: 64 B header + capacity × 72 B records, preallocated
dir/wal-00000000000001048577.log
dir/snap-00000000000000950000.snap
```

- **Record** = `{u64 seq, u32 crc32c, u32 size, Command}`. Record *i* of a segment has `seq = base + i`. Sequence numbers are dense and position-addressed, so a record is found without an index, and a gap or a stale record is detectable.
- **Append** = one 72-byte `memcpy` into the mapping. There's no syscall. The data is in the kernel's page cache the moment the `memcpy` finishes, so it survives the *process* dying.
- **Segments are preallocated** (`posix_fallocate`) **and pre-faulted** when created. An append never allocates disk blocks (which on a full disk would arrive as `SIGBUS` in the matching thread) and never takes a page fault. Creating a segment costs a few ms. `Journal::prepare()` does the first one at startup; later ones happen on the matching thread every `segment_records` commands (1M by default). A production system would pre-create the next segment from a helper thread.

### Group commit and the write-ahead rule (`engine.hpp`)

```
drain ≤256 commands ─▶ journal.append() × n ─▶ journal.commit() ─▶ match × n ─▶ reports to the out ring
                         memcpy into mmap        one msync (Batch)     
```

No report leaves the engine for a command that isn't yet durable. This is the "write-ahead" in WAL: a client never sees an ack the exchange could forget. Syncing per batch instead of per command is **group commit**. One device flush is shared by everything that arrived while the previous batch was matching. Under load the batches grow on their own, so the cost per command falls exactly when it matters. With 256 commands per flush, measured flushing is ~370x cheaper per command than flushing each one.

| `FsyncPolicy` | A commit means | Survives |
|---|---|---|
| `None` | pages are in the OS page cache | process crash (kill -9, segfault, OOM kill) |
| `Batch` | `msync(MS_SYNC)` on the batch's pages | the above + kernel panic + power loss (with a drive that honours flushes) |
| *(not built)* replicate | a standby has the batch in memory | the above + loss of the whole machine; see §9 |

### Torn writes and tail repair

A crash can leave a half-written record, either mid-`memcpy` or because a power cut persisted some pages and not others. Each record's CRC-32C covers its `seq`, `size` and payload, so a torn record fails validation, and **the first invalid record is the end of the log**.

There's one subtle trap, which a test covers. Pages aren't necessarily persisted in order, so record 35 may be torn while records 36..40, on a page that *was* written, are intact. If recovery simply resumed appending at 35, it would overwrite 35..37. The next recovery would then find a perfectly valid stale record 38 and replay a command that never happened in this history. Recovery therefore **zeroes everything after the last valid record** before appending. A segment that follows a break in the log is renamed `*.discarded`, not deleted.

### Snapshots (`snapshot.hpp`, `Exchange::save/load`)

- **Consistent for free.** A `Snapshot` control command travels through the same ring as orders. The matching thread handles it between two commands, so the image is an exact cut of the command stream with no locks, no copy-on-write and no quiescing.
- **Exact.** The image holds the session, per-symbol statistics (LTP drives stops and MPP), every resting order in queue order including iceberg reveal state, every pending stop in trigger/FIFO order, and the whole pre-open book. That includes cancelled slots, because they count against capacity and so affect when `PoolExhausted` fires. Restoring re-links nodes in the captured order, so time priority is reproduced. The pool and index *layout* is not captured, because it doesn't affect behaviour. Tests check `save(load(x)) == x` byte for byte and identical futures from six points in a trading day.
- **Labelled with the last applied sequence number.** My first version used `journal.last_seq()`. With group commit, that already counts the rest of the batch, which is journaled but not yet applied. A snapshot taken mid-batch would have claimed to include commands it didn't, and recovery would have skipped them. The differential crash test caught it: images landed at seq 10,239 instead of 10,000.
- **Atomic and validated.** The image is written to a temp file, fsynced, renamed over the old one, and then the directory is fsynced. The header carries a CRC of the payload and a fingerprint of the configuration (symbols, tick sizes, bands, capacities). An image from a different configuration is refused.
- **Retention.** The newest `keep_snapshots` (2) images are kept. The journal is retired only up to the *oldest* kept image, and only once `keep` images exist. So if the newest image is unreadable, recovery falls back to the older one and replays further.

### Recovery (`EngineRunner::enable_durability`)

1. Try images newest first: read, check CRC and fingerprint, `load()` into a fresh core. A failure discards the half-loaded core and tries the next older image.
2. Open the journal from `image.seq + 1`. Validate every segment, wipe a torn tail, discard anything after a break. If the journal starts *after* `image.seq + 1`, commands are missing and recovery **throws** rather than run with a hole.
3. Replay the suffix with output muted, because those reports were already published before the crash. Downstream consumers reconcile by sequence number.
4. Pre-create the next segment, then start matching.

Measured on the laptop: replay runs at ~4 M commands/s and loading an image is sub-millisecond for thousands of orders. Recovery time ≈ image load + (commands since the image) / 4 M per second, so snapshot frequency sets an upper bound on recovery time.

### The snapshot pause, and how to remove it

Serialising happens on the matching thread. That's ~0.5 ms for ~4k open orders and grows linearly. Three ways to take it off the critical path:
1. **Snapshot a replica, not the primary.** A standby replays the same journal (§9), so it has the same state and can pause freely. This is the usual exchange answer.
2. **`fork()` and let the child serialise** (Redis BGSAVE). Copy-on-write gives the child a frozen image. The cost is a page-table copy plus COW faults on the primary, which matters with tens of GB of state.
3. **Incremental:** serialise one instrument per command gap. Each instrument's image is consistent as of a different sequence number, which is fine because instruments are independent, but recovery then needs per-instrument replay start points.

## 9. Fault tolerance beyond one machine (design, not built)

Durability on one box doesn't survive losing the box. The standard design for a deterministic matcher is **primary/standby state-machine replication**:

- The primary assigns the sequence number (it already does: the journal seq), and ships each committed batch to one or more standbys before releasing its reports. "Durable" becomes "in memory on two machines" (a network round trip of µs) rather than "on a disk" (a flush of µs to ms).
- Standbys apply the same commands to the same deterministic engine, so they are *hot*: failover is a promotion, not a recovery.
- **Split brain** is the real hazard: an old primary that was merely slow must not keep acking. Every primary term carries an epoch number, and standbys and gateways reject messages from a lower epoch. The election itself belongs to a consensus service (Raft/ZooKeeper-style) or a deliberately simple operator-driven switch. Consensus on every order would be too slow, which is why exchanges replicate a *log* from one sequencer instead of running consensus per order.
- Market-data consumers and drop-copy clients reconcile by sequence number across a failover, the same mechanism that handles UDP gaps (§11).

## 10. Sharding (`shard_router.hpp`)

```
               ┌─▶ [SPSC] ─▶ shard 0: Exchange{RELIANCE, INFY, …} ─▶ [SPSC] ─┐
 router ───────┼─▶ [SPSC] ─▶ shard 1: Exchange{TCS, HDFCBANK, …}  ─▶ [SPSC] ─┼──▶ fan-in
 (gateway thr) └─▶ [SPSC] ─▶ shard 2: …                            ─▶ [SPSC] ─┘
```

- **Why instrument is the shard key.** Orders only ever match against orders in the same instrument, so a partition by instrument has *no* cross-shard interactions. Each shard is an unmodified `ExchangeEngine` with its own pool, index, journal and snapshots. Every order-entry message carries its instrument, so routing is one array lookup with no order-id → shard map.
- **Session broadcasts are all-or-nothing.** Pre-open, the auction, open and close must reach every shard. If shard 1's ring were full after shard 0 had accepted "open", the shards would disagree on the session. The router checks `can_push()` on every ring first, and only the producer calls it. Free space can only *grow* until the producer pushes, so a `true` answer stays true, and the pushes that follow cannot fail.
- **Ordering.** Within a shard, and so within an instrument, events come out in exactly single-engine order (tested by comparing per-instrument streams). Across shards there is no total order, and none is needed. A consumer that wants one, such as a market-data feed, stamps sequence numbers after the fan-in. The alternative, used by exchange tick-by-tick feeds that are split into several independently sequenced streams, is one stream per partition.
- **Fan-in fairness.** The fan-in drains each out ring round-robin with a per-shard batch cap, so a busy shard can't starve a quiet one's reports.
- **Balancing.** `balance_by_weight` is greedy longest-processing-time-first: heaviest symbols first, each to the currently lightest shard (within 4/3 of optimal). A single symbol hotter than total/N cannot be balanced, because one book has one writer. That shard is the system's ceiling, so a very hot symbol gets a shard to itself (the `balance_by_weight` test checks exactly that).
- **What a shard can't do:** reject an order id that is live on *another* shard. The gateway does it (§11).
- **Scaling, measured:** see README "Systems benchmarks". It's superlinear from 1→2 shards because each core's working set shrinks. Past ~4 shards the single router thread, which routes every command and drains every report, becomes the limit. The next step is one gateway per group of clients, each with its own SPSC ring into every shard (still single-producer per ring) and its own fan-in.

## 11. The network edge (`net/`)

### Order entry: `OrderGateway`

- **Event loop.** One thread, non-blocking sockets, level-triggered `epoll` (`WSAPoll` on Windows so the code and tests run there). It busy-polls with a zero timeout, like the matcher: no wake-up latency, at the cost of a core. One `recv` per ready socket per iteration keeps one chatty client from monopolising the loop.
- **Decode in place.** Each session has a fixed receive buffer. Complete messages are decoded straight into a `Command`, and a partial message waits for the next `recv`.
- **Back-pressure, not drops.** If the router reports a full ring, the message stays in the buffer and the session stops being read. The kernel socket buffer fills, the TCP window closes, and *the client* blocks. Memory stays bounded and nothing is lost (tested: a burst while the sink is full arrives complete and in order).
- **Slow consumers are cut off.** Reports queue in a fixed per-session transmit buffer. If a client stops reading and the buffer overflows, the session is closed. Blocking the gateway instead would stall every other client. (The end-to-end test and the demo client write their whole flow at once, so they configure a larger buffer. With the 1 MB default, a reader thread descheduled for a few ms tripped the policy about 1 run in 40.)
- **Order id → session table.** `ExecReport`s don't name a session, and a fill must reach *both* counterparties. The gateway records the owning session of every order id. The same table:
  - makes ids **unique exchange-wide**, across shards, which shards alone can't do;
  - refuses a cancel or modify from a session that doesn't own the order;
  - answers both with a local reject that never reaches the engine.

  The table is keyed by client-chosen ids, so it uses `FibonacciHash`, not the identity hash the engine uses for its own sequential ids (§3). Ids are unique per day; `reset_day()` clears the table.
- **Not built:** logon and authentication, cancel-on-disconnect (orders of a dropped session stay live; their reports are counted as unroutable), throttling per session, and a drop-copy session.

### Market data: `MarketDataPublisher` / `MarketDataReceiver`

- **Multicast UDP.** One send reaches every subscriber. The exchange's cost doesn't grow with the audience, and nobody receives the data before anybody else, which is a fairness requirement as much as an efficiency one.
- **Sequenced packets (MoldUDP64-style).** The header carries the sequence number of the first message and a count. UDP can lose packets, so the receiver detects loss as a jump in the sequence. The publisher advances the sequence even when a send fails, so receivers see the gap.
- **A/B line arbitration.** The same stream goes out on two independent paths. `FeedArbiter` delivers each sequence number from whichever line brings it first and drops the copy. A gap only counts if *both* lines lost it. A production arbiter would buffer briefly before declaring a gap; this one is strictly in-order.
- **Batching without waiting.** Up to 28 events go into one ≤1400-byte datagram, and the publisher flushes once per event-loop iteration. So batching amortises the syscall without delaying any event behind a timer.
- **Content.** Every public event (accepted, modified, cancelled, triggered, trade, auction trade) as a market-by-order stream. Rejections are private and never published. Reports carry no client identity, so the feed is anonymous by construction.
- **Not built:** the retransmission request server and the snapshot channel that a receiver uses to fill a gap or join late.

## 12. Not done yet, and where it would plug in

- **io_uring / kernel bypass.** The gateway's per-message costs are a `recv` syscall and a kernel-to-user copy. io_uring with registered buffers and multishot receive batches the syscalls. DPDK, `AF_XDP` or Onload/`ef_vi` remove the kernel from the path entirely. Both replace `Poller` + `recv_some` in `net/socket.hpp`; the decode, back-pressure and routing logic above them doesn't change.
- **Replication** (§9), **pre-created journal segments** (§8), **off-thread snapshots** (§8).
- **Feed recovery service** and **gateway session layer** (§11).
