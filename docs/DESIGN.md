# Design — the hot path, and why it's fast

An exchange's matching engine is not bottlenecked by database I/O; it is
bottlenecked by **how predictably fast you can process the next order**. The
whole design is organised around protecting one *hot path*.

## The hot path

```
WebSocket / REST  ──►  ring buffer  ──►  [single matching thread]  ──►  trades/reports
   (many Netty                              OrderBook (in-memory)         │
    threads, async)        ▲                no locks, no I/O              ├─► reactive stream → clients
                           │                                             └─► (parallel) journal thread → event log
                       backpressure
                    (tryPublish=false)
```

The matching thread touches only in-memory data structures and never blocks on
I/O, a lock, or a database. Everything that *could* stall it (network, journaling,
fan-out to clients) is moved off it.

## Single-writer principle (LMAX Disruptor)

The instinct under concurrency is to wrap shared state in locks. Locks mean
contention, context switches, and unpredictable tail latency. The LMAX insight:
**don't share the state — give it to one thread.** Orders are published into a
[ring buffer](../src/main/java/com/exchange/disruptor/MatchingService.java) and a
**single consumer thread** ([`MatchingHandler`](../src/main/java/com/exchange/disruptor/MatchingHandler.java))
runs all matching. Because exactly one thread ever touches the
[`OrderBook`](../src/main/java/com/exchange/engine/OrderBook.java) and
[`MatchingEngine`](../src/main/java/com/exchange/engine/MatchingEngine.java),
there is **not a single lock or `synchronized`** in the matching code.

Why a ring buffer beats a `BlockingQueue`:
- it's a pre-allocated array of reused event slots → **no per-order allocation/GC**
  on the queue itself;
- producers and the consumer touch different cache lines → **no false sharing**,
  no lock;
- the consumer processes available events in **batches**, which we exploit to
  coalesce market-data snapshots (one top-of-book per batch via `endOfBatch`).

A second consumer, the [`JournalHandler`](../src/main/java/com/exchange/disruptor/JournalHandler.java),
runs **in parallel on its own thread**, persisting every command for replay —
so durability work never sits on the matching path.

## The order book

[`OrderBook`](../src/main/java/com/exchange/engine/OrderBook.java):
`TreeMap<price, PriceLevel>` for each side (bids high→low, asks low→high) so the
best price is `firstEntry()`; each level is an `ArrayDeque` giving FIFO **time
priority**; a `HashMap<id, order>` makes cancel O(1). Cancellation is **lazy** —
mark the order dead and skip it when the matcher reaches it — so cancels never
walk a queue. Together that's **price-time priority** with O(1) best-price access
and O(1) cancel.

## Determinism

Same input ⇒ same output. The matcher consumes commands in ring order (= arrival
order = time priority) and trade timestamps come from the **input command**, not
the wall clock. So replaying the journal through a fresh engine reproduces the
exact same trades and book — which is what makes the event log a valid recovery
mechanism and the whole engine auditable. Proven by `DeterminismReplayTest`.

## Backpressure

The ring is **bounded**. Under a burst, `tryPublishEvent` returns `false` instead
of letting the producer queue unbounded work and exhaust memory; the client gets
`BUSY` (HTTP 503 / dropped WS) and can retry. On egress, a slow WebSocket client
can't stall the matcher either — the multicast sink has a bounded buffer and
drops to that client. Backpressure is a feature, not a crash.

## Measuring latency honestly (coordinated omission)

The most common benchmarking mistake: flood a queue and time how long events sit
in it. That measures **queue depth under saturation**, not the engine, and it
**hides the tail** (the slow request delays everything behind it, but you only
record one slow number). This is *coordinated omission* (Gil Tene).

So [`LatencyBenchmarkTest`](../src/test/java/com/exchange/LatencyBenchmarkTest.java)
does two separate things:
1. **Throughput** — closed-loop flood, report sustained orders/sec.
2. **Latency** — **open-loop** at a paced rate well below saturation, timestamp
   taken at the order's **intended** send time (so if we ever fall behind, the
   delay is counted, not omitted). Reported with **HdrHistogram** percentiles.

### Representative result (this dev machine, JDK 21 / G1, ~16 cores)

```
throughput (single writer, saturated):  ~3.6 M orders/sec
latency @ 500k orders/sec offered (ingest → matched):
   p50 ≈ 0.7 µs    p90 ≈ 1.5 µs    p99 ≈ 60 µs    p99.9 ≈ 7.5 ms
```

p50–p99 are sub-microsecond to tens of microseconds — that's the lock-free single
writer doing its job. The **p99.9 tail (~ms) is the JVM**: minor GC pauses plus
the `Trade`/`ExecutionReport` objects the engine allocates per match. The honest
production fixes are well known and are the natural next step:
**zero-allocation matching** (object/flyweight reuse, primitive fields), **thread
pinning** (isolate the matching core), and a **low-pause collector** tuned for it.
Reporting *and explaining* the tail is the point — not pretending it isn't there.
