package com.exchange.disruptor;

import com.exchange.domain.Command;

/**
 * Mutable slot in the ring buffer. Pre-allocated once (the ring is a fixed array
 * of these), so steady-state matching does no allocation — the producer just
 * fills the fields. {@code ingestNanos} is stamped at publish to measure the
 * ingest→matched latency.
 */
public final class CommandEvent {
    public Command command;
    public long ingestNanos;
}
