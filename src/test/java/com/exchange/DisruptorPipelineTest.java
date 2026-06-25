package com.exchange;

import com.exchange.disruptor.MatchingService;
import com.exchange.domain.OrderType;
import com.exchange.domain.Side;
import com.exchange.domain.Trade;
import com.exchange.engine.MatchingEngine;
import com.exchange.marketdata.MarketDataPublisher;
import com.exchange.metrics.LatencyMetrics;
import com.exchange.persistence.InMemoryEventLog;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end through the real Disruptor pipeline: publish via the gateway, match
 * on the single writer, observe trades on the reactive stream, and confirm the
 * parallel journaller persisted every command. */
class DisruptorPipelineTest {

    @Test
    void orders_published_to_the_ring_are_matched_and_streamed_and_journalled() throws Exception {
        MatchingEngine engine = new MatchingEngine();
        InMemoryEventLog journal = new InMemoryEventLog();
        MarketDataPublisher publisher = new MarketDataPublisher();
        LatencyMetrics metrics = new LatencyMetrics(new SimpleMeterRegistry());
        MatchingService svc = new MatchingService(engine, journal, publisher, metrics, 1024, true);
        svc.start();
        try {
            List<Trade> trades = new CopyOnWriteArrayList<>();
            Disposable sub = publisher.stream()
                    .filter(ev -> "TRADE".equals(ev.type()))
                    .subscribe(ev -> trades.add(ev.trade()));

            svc.submitNewOrder(Side.SELL, OrderType.LIMIT, 100, 5);
            long buyId = svc.submitNewOrder(Side.BUY, OrderType.LIMIT, 100, 3);
            assertThat(buyId).isGreaterThan(0);

            await(() -> !trades.isEmpty());
            assertThat(trades.get(0).price()).isEqualTo(100);
            assertThat(trades.get(0).quantity()).isEqualTo(3);

            await(() -> svc.journaledCount() == 2);   // journaller persisted both commands
            assertThat(svc.journaledCount()).isEqualTo(2);

            sub.dispose();
        } finally {
            svc.stop();
        }
    }

    private static void await(java.util.function.BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3000;
        while (!cond.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(2);
        }
    }
}
