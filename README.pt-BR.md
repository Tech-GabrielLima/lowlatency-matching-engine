# matching-engine — um motor de matching de baixa latência

> **Idiomas:** [English](README.md) · **Português**

> O coração de uma bolsa: um **order book** in-memory que casa ordens de compra e
> venda em tempo real com **prioridade preço-tempo**, recebe ordens via
> **WebSocket** reativo e devolve os trades instantaneamente. Aqui o gargalo não é
> I/O de banco — é **latência de microssegundos e throughput**. Então é
> concorrência de verdade (padrão **single-writer / LMAX Disruptor**), não
> `synchronized` espalhado.

Stack: **Spring WebFlux** (reativo, non-blocking) + **LMAX Disruptor** (ring
buffer single-writer) + **Micrometer/Prometheus** + **HdrHistogram**.

---

## Medido aqui (`./mvnw test`, JDK 21 / G1, máquina ~16 núcleos)

```
throughput (single writer, saturado):  ~3.6 M ordens/seg
latência @ 500k ordens/seg ofertadas (ingest → matched):
   p50 ≈ 0,7 µs    p90 ≈ 1,5 µs    p99 ≈ 60 µs    p99.9 ≈ 7,5 ms (cauda de GC do JVM)
```

| O que prova | Teste | Resultado |
|---|---|---|
| **Cauda de latência sob carga** (medida *sem coordinated omission*) | `LatencyBenchmarkTest` | p50 ~0,7µs, p99 ~60µs |
| **Determinismo + replay/recuperação** | `DeterminismReplayTest` | replay do journal ⇒ trades e book idênticos |
| Prioridade preço-tempo, partial fills, market vs limit, cancel | `MatchingEngineTest` | 9/9 |
| Pipeline single-writer ponta a ponta (match + stream + journal) | `DisruptorPipelineTest` | trades transmitidos, todo comando journaled |
| **Backpressure limitado** (sem crescimento de memória ilimitado) | `BackpressureTest` | ring cheio ⇒ publish rejeitado, não bufferizado |

`13 testes, BUILD SUCCESS.` Os números p50–p99 são o single writer lock-free; a
cauda p99.9 em ms é o JVM (GC + alocação por match) — medida e explicada, não
escondida. Detalhamento: **[docs/DESIGN.md](docs/DESIGN.md)**.

---

## Por que impressiona

- **Single-writer, zero locks.** As ordens passam por um ring buffer até **uma**
  thread de matching, então o order book **não tem lock nem `synchronized` em
  lugar nenhum** — a arquitetura LMAX que deixa uma thread casar milhões de
  ordens/seg com latência previsível.
- **Latência honesta.** Throughput medido em malha fechada; latência medida em
  **malha aberta com ritmo controlado e timestamp no tempo pretendido** (a
  correção de Gil Tene para *coordinated omission*), reportada como cauda
  HdrHistogram. Defender o p99 é o jogo todo.
- **Determinístico e replayável.** Mesmo fluxo de comandos ⇒ mesmos trades
  (timestamps vêm do input, não do relógio). O journal reconstrói o motor após
  um crash — provado por teste.
- **Borda reativa, núcleo limitado.** WebFlux/Netty lida com muitas conexões
  assíncronas; um ring limitado aplica **backpressure** para que uma rajada
  retorne `BUSY` em vez de um OOM.

---

## Arquitetura

```
WebSocket / REST ─►  ring buffer limitado ─►  [ÚNICA thread de matching]  ─►  trades/reports
 (Netty, async)         │ tryPublish=false         OrderBook (in-memory,         │
                        │  = backpressure           TreeMap + FIFO, sem locks)    ├─► stream reativo → clientes
                        ▼                                                         └─► thread paralela de journal → event log → replay
```

```
src/main/java/com/exchange/
├── domain/        Order, Trade, ExecutionReport, Command (sealed), Side/OrderType, BookSnapshot
├── engine/        OrderBook (níveis TreeMap + FIFO, cancel O(1)) + MatchingEngine (single writer)
├── disruptor/     CommandEvent, MatchingHandler (o único writer), JournalHandler, MatchingService (gateway+backpressure)
├── persistence/   EventLog + InMemoryEventLog + ReplayService (recuperação determinística)
├── marketdata/    MarketDataPublisher (sink do Reactor) + OutputEvent
├── metrics/       LatencyMetrics (histograma de percentis Micrometer → Prometheus)
└── api/           OrderWebSocketHandler (/ws/orders) + controllers REST
```

---

## Como rodar

```bash
./mvnw test          # todos os testes + o benchmark de latência (imprime o histograma)
./mvnw spring-boot:run
```

Enviar ordens (REST) e ver o book / stream:

```bash
# sell que descansa, depois um buy que cruza
curl -XPOST localhost:8080/orders -H 'Content-Type: application/json' \
     -d '{"side":"SELL","type":"LIMIT","price":100,"quantity":5}'
curl -XPOST localhost:8080/orders -H 'Content-Type: application/json' \
     -d '{"side":"BUY","type":"LIMIT","price":100,"quantity":3}'

curl localhost:8080/book                      # {"bestBidPrice":100,"bestBidQuantity":2,...}
curl localhost:8080/stream                    # stream SSE de trades/reports/snapshots
curl localhost:8080/actuator/prometheus | grep matching_latency   # métricas p50/p99/p999
```

WebSocket (ingest + market data): conecte em `ws://localhost:8080/ws/orders`, envie
`{"action":"NEW","side":"BUY","type":"LIMIT","price":100,"quantity":3}` (ou
`{"action":"CANCEL","orderId":42}`) e receba o stream ao vivo de
`TRADE`/`REPORT`/`BOOK`.

### Observabilidade (Prometheus + Grafana)

```bash
cd ops && docker compose up -d     # Prometheus :9090, Grafana :3000
# latência p99:  histogram_quantile(0.99, sum(rate(matching_latency_seconds_bucket[1m])) by (le))
```

---

## O que ficou de fora de propósito / próximos passos

- **Matching com zero alocação** (reuso de objetos / flyweights) para esmagar a
  cauda p99.9 de GC; **pinning** do núcleo de matching; GC de baixa pausa afinado.
- Event log persistente (arquivo/Kafka) + snapshots para recuperação rápida (a
  interface `EventLog` é o ponto de extensão).
- Market data L2 (profundidade completa), self-trade prevention, mais tipos de
  ordem (IOC/FOK/stop), sharding multi-instrumento (um writer por símbolo).

---

## Referências

- LMAX — *The Disruptor: High Performance Inter-Thread Messaging* (Thompson et al.).
- M. Thompson — *Mechanical Sympathy*; princípio single-writer.
- Gil Tene — *How NOT to Measure Latency* (coordinated omission).
- HdrHistogram; docs do Spring WebFlux & Project Reactor.

---

*Código/comentários em inglês; README em inglês em [README.md](README.md).
Licença MIT. Companheiro de backend do [ledger](../ledger) e do portfólio de
sistemas ([cudakit](../cudakit), [nabla](../nabla), [nanollm](../nanollm)).*
