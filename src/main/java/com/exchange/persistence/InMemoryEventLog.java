package com.exchange.persistence;

import com.exchange.domain.Command;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * In-memory journal. The journaller thread appends; replay reads. A
 * ConcurrentLinkedQueue keeps append O(1) and lock-free so journalling never
 * stalls the pipeline.
 */
@Component
public class InMemoryEventLog implements EventLog {

    private final ConcurrentLinkedQueue<Command> log = new ConcurrentLinkedQueue<>();

    @Override
    public void append(Command command) {
        log.add(command);
    }

    @Override
    public List<Command> readAll() {
        return List.copyOf(log);
    }

    @Override
    public long size() {
        return log.size();
    }
}
