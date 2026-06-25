package com.exchange.marketdata;

import com.exchange.domain.BookSnapshot;
import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Trade;
import com.exchange.engine.EngineOutput;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * Bridges the single matching thread to the reactive world. The matcher pushes
 * trades / reports / snapshots here (cheap, non-blocking {@code tryEmitNext});
 * any number of WebSocket subscribers consume the resulting {@link Flux}. A
 * multicast sink with a bounded buffer applies backpressure on the EGRESS side
 * (a slow client cannot stall the matcher — its events are dropped to it, not
 * blocked).
 */
@Component
public class MarketDataPublisher implements EngineOutput {

    private final Sinks.Many<OutputEvent> sink =
            Sinks.many().multicast().onBackpressureBuffer(1 << 16, false);

    private volatile BookSnapshot latest = new BookSnapshot(0, 0, 0, 0);

    public Flux<OutputEvent> stream() {
        return sink.asFlux();
    }

    public BookSnapshot latest() {
        return latest;
    }

    @Override
    public void onTrade(Trade trade) {
        sink.tryEmitNext(OutputEvent.trade(trade));
    }

    @Override
    public void onReport(ExecutionReport report) {
        sink.tryEmitNext(OutputEvent.report(report));
    }

    /** Called once per Disruptor batch (coalesced) with the current top of book. */
    public void acceptSnapshot(BookSnapshot snapshot) {
        this.latest = snapshot;
        sink.tryEmitNext(OutputEvent.book(snapshot));
    }
}
