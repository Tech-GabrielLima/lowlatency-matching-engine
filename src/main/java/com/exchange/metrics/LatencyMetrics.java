package com.exchange.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Live latency + throughput metrics. The matching latency Timer publishes a
 * percentile histogram (p50/p95/p99/p999) to Prometheus, so Grafana can show the
 * tail under load — the number that actually matters for an exchange.
 */
@Component
public class LatencyMetrics {

    private final Timer matchLatency;
    private final Counter ordersProcessed;
    private final Counter tradesGenerated;
    private final Counter backpressureRejections;

    public LatencyMetrics(MeterRegistry registry) {
        this.matchLatency = Timer.builder("matching.latency")
                .description("ingest→matched latency")
                .publishPercentiles(0.5, 0.95, 0.99, 0.999)
                .publishPercentileHistogram()
                .register(registry);
        this.ordersProcessed = Counter.builder("matching.orders.processed").register(registry);
        this.tradesGenerated = Counter.builder("matching.trades.generated").register(registry);
        this.backpressureRejections = Counter.builder("matching.backpressure.rejections").register(registry);
    }

    public void recordLatencyNanos(long nanos) {
        matchLatency.record(nanos, TimeUnit.NANOSECONDS);
        ordersProcessed.increment();
    }

    public void recordTrade() {
        tradesGenerated.increment();
    }

    public void recordBackpressureRejection() {
        backpressureRejections.increment();
    }
}
