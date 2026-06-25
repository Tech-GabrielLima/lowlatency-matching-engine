package com.exchange.disruptor;

import com.exchange.domain.BookSnapshot;
import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Trade;
import com.exchange.engine.EngineOutput;
import com.exchange.engine.MatchingEngine;
import com.exchange.metrics.LatencyMetrics;
import com.lmax.disruptor.EventHandler;

import java.util.function.Consumer;

/**
 * THE single writer. This is the only thread that ever touches the matching
 * engine and order book, so the engine needs no locks at all. It records the
 * ingest→matched latency for every command and, once per batch, publishes a
 * top-of-book snapshot — using the Disruptor's {@code endOfBatch} flag to
 * coalesce market-data updates automatically under load.
 */
public final class MatchingHandler implements EventHandler<CommandEvent> {

    private final MatchingEngine engine;
    private final LatencyMetrics metrics;
    private final EngineOutput output;
    private final Consumer<BookSnapshot> onBatchEnd;

    public MatchingHandler(MatchingEngine engine, EngineOutput downstream, LatencyMetrics metrics,
                           Consumer<BookSnapshot> onBatchEnd) {
        this.engine = engine;
        this.metrics = metrics;
        this.onBatchEnd = onBatchEnd;
        this.output = new EngineOutput() {
            @Override
            public void onTrade(Trade trade) {
                metrics.recordTrade();
                downstream.onTrade(trade);
            }

            @Override
            public void onReport(ExecutionReport report) {
                downstream.onReport(report);
            }
        };
    }

    @Override
    public void onEvent(CommandEvent event, long sequence, boolean endOfBatch) {
        engine.process(event.command, output);
        metrics.recordLatencyNanos(System.nanoTime() - event.ingestNanos);
        if (endOfBatch && onBatchEnd != null) {
            onBatchEnd.accept(engine.book().snapshot());
        }
    }
}
