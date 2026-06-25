package com.exchange.disruptor;

import com.exchange.persistence.EventLog;
import com.lmax.disruptor.EventHandler;

/**
 * Parallel consumer that journals every command — on its OWN thread, so I/O for
 * durability never sits on the matching hot path. Replaying this journal rebuilds
 * the engine after a crash. (For strict durability you would gate the matcher
 * behind this handler; here they run in parallel for lowest matching latency.)
 */
public final class JournalHandler implements EventHandler<CommandEvent> {

    private final EventLog log;

    public JournalHandler(EventLog log) {
        this.log = log;
    }

    @Override
    public void onEvent(CommandEvent event, long sequence, boolean endOfBatch) {
        log.append(event.command);
    }
}
