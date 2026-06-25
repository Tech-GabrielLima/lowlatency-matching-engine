package com.exchange;

import com.exchange.disruptor.CommandEvent;
import com.exchange.domain.Command;
import com.exchange.domain.Order;
import com.exchange.domain.OrderType;
import com.exchange.domain.Side;
import com.exchange.engine.EngineOutput;
import com.exchange.engine.MatchingEngine;
import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The headline numbers, measured CORRECTLY:
 *
 *  1. Throughput — closed-loop flood: orders/sec the single writer sustains at
 *     100% utilisation.
 *  2. Latency — OPEN-LOOP at a paced rate well below saturation, timestamp taken
 *     at the *intended* send time. Flooding a queue and timing how long events
 *     sit in it measures queue depth, not the engine, and hides the tail
 *     (coordinated omission). The workload is pre-generated and published via the
 *     raw claim API so the producer loop allocates nothing and can hold the pace.
 *
 * Runs as part of {@code mvn test}; prints the histogram.
 */
class LatencyBenchmarkTest {

    @Test
    void throughput_and_latency_under_load() {
        final int n = 1_000_000;
        final Command[] cmds = preGenerate(n);

        Histogram histogram = new Histogram(3);
        MatchingEngine engine = new MatchingEngine();
        AtomicLong processed = new AtomicLong();
        AtomicBoolean recording = new AtomicBoolean(false);

        Disruptor<CommandEvent> disruptor = new Disruptor<>(CommandEvent::new, 1 << 16,
                DaemonThreadFactory.INSTANCE, ProducerType.SINGLE, new BusySpinWaitStrategy());
        EventHandler<CommandEvent> handler = (event, seq, endOfBatch) -> {
            engine.process(event.command, EngineOutput.NOOP);
            if (recording.get()) {
                histogram.recordValue(System.nanoTime() - event.ingestNanos);
            }
            processed.incrementAndGet();
        };
        disruptor.handleEventsWith(handler);
        RingBuffer<CommandEvent> ring = disruptor.start();

        // ---- Phase 1: throughput (closed-loop, saturate the writer) ----
        long t0 = System.nanoTime();
        for (int i = 0; i < n; i++) {
            publish(ring, cmds[i], System.nanoTime());
        }
        await(() -> processed.get() >= n);
        double throughput = n / ((System.nanoTime() - t0) / 1e9);

        // ---- Phase 2: latency (open-loop, paced at ~500k/sec) ----
        final long targetRate = 500_000;
        final long intervalNs = 1_000_000_000L / targetRate;
        recording.set(true);
        long base = System.nanoTime();
        for (int i = 0; i < n; i++) {
            long scheduled = base + (long) i * intervalNs;       // intended send time
            while (System.nanoTime() < scheduled) {
                Thread.onSpinWait();
            }
            publish(ring, cmds[i], scheduled);                   // stamp the intended time
        }
        await(() -> histogram.getTotalCount() >= n);
        disruptor.shutdown();

        System.out.println("================ MATCHING ENGINE PERFORMANCE ================");
        System.out.printf("throughput (single writer, saturated): %,.0f orders/sec%n", throughput);
        System.out.printf("latency @ %,d orders/sec offered (ingest -> matched):%n", targetRate);
        System.out.printf("   p50=%,d ns   p90=%,d ns   p99=%,d ns   p99.9=%,d ns   max=%,d ns%n",
                histogram.getValueAtPercentile(50), histogram.getValueAtPercentile(90),
                histogram.getValueAtPercentile(99), histogram.getValueAtPercentile(99.9),
                histogram.getMaxValue());
        System.out.println("=============================================================");

        assertThat(histogram.getTotalCount()).isEqualTo(n);
        assertThat(histogram.getValueAtPercentile(99)).isLessThan(1_000_000);  // p99 < 1ms
    }

    private static void publish(RingBuffer<CommandEvent> ring, Command cmd, long ts) {
        long seq = ring.next();                     // raw claim: no per-publish lambda allocation
        try {
            CommandEvent e = ring.get(seq);
            e.command = cmd;
            e.ingestNanos = ts;
        } finally {
            ring.publish(seq);
        }
    }

    private static Command[] preGenerate(int n) {
        Random rnd = new Random(1);
        Command[] cmds = new Command[n];
        for (int i = 0; i < n; i++) {
            long id = i + 1;
            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
            long price = 99 + rnd.nextInt(3);        // tight band => heavy matching
            long qty = 1 + rnd.nextInt(5);
            cmds[i] = new Command.NewOrder(new Order(id, side, OrderType.LIMIT, price, qty, id, 0));
        }
        return cmds;
    }

    private static void await(java.util.function.BooleanSupplier cond) {
        long deadline = System.currentTimeMillis() + 60_000;
        while (!cond.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.onSpinWait();
        }
    }
}
