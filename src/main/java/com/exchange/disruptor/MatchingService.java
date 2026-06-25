package com.exchange.disruptor;

import com.exchange.domain.Command;
import com.exchange.domain.Order;
import com.exchange.domain.OrderType;
import com.exchange.domain.Side;
import com.exchange.engine.MatchingEngine;
import com.exchange.marketdata.MarketDataPublisher;
import com.exchange.metrics.LatencyMetrics;
import com.exchange.persistence.EventLog;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Sets up the single-writer pipeline and is the ingest gateway. Orders are
 * published into a bounded ring buffer; one thread (the {@link MatchingHandler})
 * consumes and matches them, while a parallel {@link JournalHandler} thread
 * persists them off the hot path. Publishing uses {@code tryPublishEvent}: if the
 * ring is full the call returns false — that is the backpressure signal, surfaced
 * to the client as BUSY instead of blowing up memory.
 */
@Component
public class MatchingService {

    private static final Logger log = LoggerFactory.getLogger(MatchingService.class);

    private final MatchingEngine engine;
    private final EventLog eventLog;
    private final MarketDataPublisher publisher;
    private final LatencyMetrics metrics;
    private final int ringSize;
    private final boolean journalEnabled;

    private Disruptor<CommandEvent> disruptor;
    private RingBuffer<CommandEvent> ring;
    private final AtomicLong sequence = new AtomicLong(0);

    public MatchingService(MatchingEngine engine, EventLog eventLog, MarketDataPublisher publisher,
                           LatencyMetrics metrics,
                           @Value("${exchange.ring-size:65536}") int ringSize,
                           @Value("${exchange.journal-enabled:true}") boolean journalEnabled) {
        this.engine = engine;
        this.eventLog = eventLog;
        this.publisher = publisher;
        this.metrics = metrics;
        this.ringSize = ringSize;
        this.journalEnabled = journalEnabled;
    }

    @PostConstruct
    public void start() {
        ThreadFactory tf = r -> {
            Thread t = new Thread(r);
            t.setName("matching-pipeline");
            t.setDaemon(true);
            return t;
        };
        disruptor = new Disruptor<>(CommandEvent::new, ringSize, tf,
                ProducerType.MULTI, new YieldingWaitStrategy());
        MatchingHandler matching = new MatchingHandler(engine, publisher, metrics, publisher::acceptSnapshot);
        if (journalEnabled) {
            // journaller and matcher consume the same ring in parallel, each on its own thread
            disruptor.handleEventsWith(new JournalHandler(eventLog), matching);
        } else {
            disruptor.handleEventsWith(matching);
        }
        ring = disruptor.start();
        log.info("matching pipeline started (ringSize={}, journal={})", ringSize, journalEnabled);
    }

    @PreDestroy
    public void stop() {
        if (disruptor != null) {
            disruptor.shutdown();
        }
    }

    /** Publish a command; false => ring full (backpressure). */
    public boolean publish(Command command) {
        boolean ok = ring.tryPublishEvent((event, seq) -> {
            event.command = command;
            event.ingestNanos = System.nanoTime();
        });
        if (!ok) {
            metrics.recordBackpressureRejection();
        }
        return ok;
    }

    /** Submit a new order. Returns the assigned order id, or -1 on backpressure. */
    public long submitNewOrder(Side side, OrderType type, long price, long quantity) {
        long id = sequence.incrementAndGet();
        Order order = new Order(id, side, type, type == OrderType.MARKET ? 0 : price, quantity,
                id, System.nanoTime());
        return publish(new Command.NewOrder(order)) ? id : -1L;
    }

    /** Submit a cancel. Returns false on backpressure. */
    public boolean submitCancel(long orderId) {
        long id = sequence.incrementAndGet();
        return publish(new Command.CancelOrder(orderId, id, System.nanoTime()));
    }

    public MarketDataPublisher marketData() {
        return publisher;
    }

    public long journaledCount() {
        return eventLog.size();
    }
}
