package com.exchange;

import com.exchange.disruptor.CommandEvent;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.Sequence;
import com.lmax.disruptor.YieldingWaitStrategy;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Backpressure: the ring is bounded, so when the consumer can't keep up,
 * {@code tryPublishEvent} returns false instead of letting the producer pile up
 * unbounded work and blow up memory. Here a gating sequence that never advances
 * simulates a stalled consumer; publishing must fail once the ring is full.
 */
class BackpressureTest {

    @Test
    void publishing_into_a_full_ring_is_rejected() {
        int size = 8;
        RingBuffer<CommandEvent> ring =
                RingBuffer.createMultiProducer(CommandEvent::new, size, new YieldingWaitStrategy());
        ring.addGatingSequences(new Sequence(-1));   // a consumer stuck at the start

        int accepted = 0;
        boolean rejectedEventually = false;
        for (int i = 0; i < size + 5; i++) {
            boolean ok = ring.tryPublishEvent((event, seq) -> event.ingestNanos = seq);
            if (ok) {
                accepted++;
            } else {
                rejectedEventually = true;
            }
        }

        assertThat(accepted).isEqualTo(size);        // exactly the capacity got in
        assertThat(rejectedEventually).isTrue();     // the rest were back-pressured, not buffered
    }
}
