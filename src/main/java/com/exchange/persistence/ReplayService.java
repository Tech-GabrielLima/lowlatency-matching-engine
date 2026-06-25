package com.exchange.persistence;

import com.exchange.domain.Command;
import com.exchange.engine.EngineOutput;
import com.exchange.engine.MatchingEngine;

import java.util.List;

/** Rebuilds engine state by replaying the journal — crash recovery, and proof
 * of determinism (same commands ⇒ same trades). */
public final class ReplayService {

    private ReplayService() {
    }

    public static int replay(EventLog log, MatchingEngine engine, EngineOutput out) {
        List<Command> commands = log.readAll();
        for (Command c : commands) {
            engine.process(c, out);
        }
        return commands.size();
    }
}
