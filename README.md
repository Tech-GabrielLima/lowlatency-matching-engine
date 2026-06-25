# matching-engine — a low-latency order-matching engine

> **Languages:** **English** · [Português](README.pt-BR.md)

> The heart of an exchange: an in-memory **order book** that matches buy/sell
> orders in real time with **price-time priority**, ingests orders over a
> reactive **WebSocket**, and streams trades back instantly. The bottleneck here
> isn't database I/O — it's **microsecond latency and throughput**. So this is
> real concurrency (the **single-writer / LMAX Disruptor** pattern), not
> `synchronized` sprinkled everywhere.

Stack: **Spring WebFlux** (reactive, non-blocking) + **LMAX Disruptor**
(single-writer ring buffer) + **Micrometer/Prometheus** + **HdrHistogram**.

---

## Measured here (`./mvnw test`, JDK 21 / G1, ~16-core dev box)

```
throughput (single writer, saturated):  ~3.6 M orders/sec
latency @ 500k orders/sec offered (ingest → matched):
   p50 ≈ 0.7 µs    p90 ≈ 1.5 µs    p99 ≈ 60 µs    p99.9 ≈ 7.5 ms (JVM GC tail)
```

| What it proves | Test | Result |
|---|---|---|
| **Latency tail under load** (measured *without coordinated omission*) | `LatencyBenchmarkTest` | p50 ~0.7µs, p99 ~60µs |
| **Determinism + replay/recovery** | `DeterminismReplayTest` | replayed journal ⇒ identical trades & book |
| Price-time priority, partial fills, market vs limit, cancel | `MatchingEngineTest` | 9/9 |
| Single-writer pipeline end-to-end (match + stream + journal) | `DisruptorPipelineTest` | trades streamed, every command journalled |
| **Bounded backpressure** (no unbounded memory growth) | `BackpressureTest` | full ring ⇒ publish rejected, not buffered |

`13 tests, BUILD SUCCESS.` The p50–p99 numbers are the lock-free single writer; the
p99.9 ms tail is the JVM (GC + per-match allocation) — measured and explained, not
hidden. Deep dive: **[docs/DESIGN.md](docs/DESIGN.md)**.

---

## Why this is impressive

- **Single-writer, zero locks.** Orders flow through a ring buffer to **one**
  matching thread, so the order book has **no lock or `synchronized` anywhere** —
  the LMAX architecture that lets a single thread match millions of orders/sec
  with predictable latency.
- **Honest latency.** Throughput is measured closed-loop; latency is measured
  **open-loop at a paced rate with intended-time stamping** (the Gil-Tene fix for
  *coordinated omission*), and reported as an HdrHistogram tail. Defending a p99
  is the whole game.
- **Deterministic & replayable.** Same command stream ⇒ same trades (timestamps
  come from the input, not the clock). The journal can rebuild the engine after a
  crash — proven by a test.
- **Reactive edge, bounded core.** WebFlux/Netty handles many async connections;
  a bounded ring applies **backpressure** so a burst returns `BUSY` instead of an
  OOM.

---

## Architecture

```
WebSocket / REST ─►  bounded ring buffer ─►  [SINGLE matching thread]  ─►  trades/reports
 (Netty, async)          │ tryPublish=false        OrderBook (in-memory,        │
                         │  = backpressure          TreeMap + FIFO, no locks)    ├─► reactive stream → clients
                         ▼                                                       └─► parallel journal thread → event log → replay
```

```
src/main/java/com/exchange/
├── domain/        Order, Trade, ExecutionReport, Command (sealed), Side/OrderType, BookSnapshot
├── engine/        OrderBook (TreeMap price levels + FIFO, O(1) cancel) + MatchingEngine (single writer)
├── disruptor/     CommandEvent, MatchingHandler (the one writer), JournalHandler, MatchingService (gateway+backpressure)
├── persistence/   EventLog + InMemoryEventLog + ReplayService (deterministic recovery)
├── marketdata/    MarketDataPublisher (Reactor sink) + OutputEvent
├── metrics/       LatencyMetrics (Micrometer percentile histogram → Prometheus)
└── api/           OrderWebSocketHandler (/ws/orders) + REST controllers
```

---

## Run it

```bash
./mvnw test          # all tests + the latency benchmark (prints the histogram)
./mvnw spring-boot:run
```

Submit orders (REST) and watch the book / stream:

```bash
# resting sell, then a crossing buy
curl -XPOST localhost:8080/orders -H 'Content-Type: application/json' \
     -d '{"side":"SELL","type":"LIMIT","price":100,"quantity":5}'
curl -XPOST localhost:8080/orders -H 'Content-Type: application/json' \
     -d '{"side":"BUY","type":"LIMIT","price":100,"quantity":3}'

curl localhost:8080/book                      # {"bestBidPrice":100,"bestBidQuantity":2,...}
curl localhost:8080/stream                    # SSE stream of trades/reports/snapshots
curl localhost:8080/actuator/prometheus | grep matching_latency   # p50/p99/p999 metrics
```

WebSocket ingest + market data: connect to `ws://localhost:8080/ws/orders`, send
`{"action":"NEW","side":"BUY","type":"LIMIT","price":100,"quantity":3}` (or
`{"action":"CANCEL","orderId":42}`), and receive the live `TRADE`/`REPORT`/`BOOK`
stream.

### Observability (Prometheus + Grafana)

```bash
cd ops && docker compose up -d     # Prometheus :9090, Grafana :3000
# p99 latency:  histogram_quantile(0.99, sum(rate(matching_latency_seconds_bucket[1m])) by (le))
```

---

## What's deliberately left out / next steps

- **Zero-allocation matching** (object reuse / flyweights) to crush the p99.9 GC
  tail; **thread pinning** of the matching core; a low-pause GC tuned for it.
- Persistent (file/Kafka) event log + snapshotting for fast recovery (the
  `EventLog` interface is the seam).
- L2 market data (full depth), self-trade prevention, more order types
  (IOC/FOK/stop), multi-instrument sharding (one writer per symbol).

---

## References

- LMAX — *The Disruptor: High Performance Inter-Thread Messaging* (Thompson et al.).
- M. Thompson — *Mechanical Sympathy*; single-writer principle.
- Gil Tene — *How NOT to Measure Latency* (coordinated omission).
- Dao/HdrHistogram; Spring WebFlux & Project Reactor docs.

---

*Code/comments in English; Portuguese README at [README.pt-BR.md](README.pt-BR.md).
MIT License. Backend companion to [ledger](../ledger) and the systems portfolio
([cudakit](../cudakit), [nabla](../nabla), [nanollm](../nanollm)).*
