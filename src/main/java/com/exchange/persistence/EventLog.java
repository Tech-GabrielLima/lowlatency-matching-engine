package com.exchange.persistence;

import com.exchange.domain.Command;

import java.util.List;

/**
 * Append-only journal of commands — the durable ground truth. It is written off
 * the matching hot path (by a separate Disruptor consumer), and replaying it
 * through a fresh engine reconstructs the exact same book and trades.
 *
 * The in-memory implementation here is enough to demonstrate replay; swapping in
 * a file- or Kafka-backed log is just another implementation of this interface.
 */
public interface EventLog {
    void append(Command command);

    List<Command> readAll();

    long size();
}
