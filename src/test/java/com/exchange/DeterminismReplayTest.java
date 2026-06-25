package com.exchange;

import com.exchange.domain.Command;
import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Order;
import com.exchange.domain.OrderType;
import com.exchange.domain.Side;
import com.exchange.domain.Trade;
import com.exchange.engine.EngineOutput;
import com.exchange.engine.MatchingEngine;
import com.exchange.persistence.InMemoryEventLog;
import com.exchange.persistence.ReplayService;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Determinism + replay/recovery: the same command stream, replayed through a
 * fresh engine, reproduces the exact same trades and the exact same book. This
 * is what makes the event log a valid recovery mechanism and the engine
 * auditable.
 */
class DeterminismReplayTest {

    static final class Collector implements EngineOutput {
        final List<Trade> trades = new ArrayList<>();
        final List<ExecutionReport> reports = new ArrayList<>();
        public void onTrade(Trade t) { trades.add(t); }
        public void onReport(ExecutionReport r) { reports.add(r); }
    }

    private List<Command> randomWorkload(int n, long seed) {
        Random rnd = new Random(seed);
        List<Command> cmds = new ArrayList<>();
        List<Long> live = new ArrayList<>();
        long id = 0;
        for (int i = 0; i < n; i++) {
            if (!live.isEmpty() && rnd.nextInt(10) == 0) {           // ~10% cancels
                long target = live.remove(rnd.nextInt(live.size()));
                cmds.add(new Command.CancelOrder(target, ++id, id));
            } else {
                long oid = ++id;
                Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
                long price = 95 + rnd.nextInt(11);                  // tight band -> lots of matches
                long qty = 1 + rnd.nextInt(10);
                OrderType type = rnd.nextInt(20) == 0 ? OrderType.MARKET : OrderType.LIMIT;
                cmds.add(new Command.NewOrder(new Order(oid, side, type,
                        type == OrderType.MARKET ? 0 : price, qty, oid, oid)));
                live.add(oid);
            }
        }
        return cmds;
    }

    @Test
    void replaying_the_journal_reproduces_identical_trades_and_book() {
        List<Command> workload = randomWorkload(2000, 42);

        // run #1: process live, journalling each command
        InMemoryEventLog journal = new InMemoryEventLog();
        MatchingEngine engine1 = new MatchingEngine();
        Collector run1 = new Collector();
        for (Command c : workload) {
            journal.append(c);
            engine1.process(c, run1);
        }

        // run #2: a fresh engine replays the journal
        MatchingEngine engine2 = new MatchingEngine();
        Collector run2 = new Collector();
        int replayed = ReplayService.replay(journal, engine2, run2);

        assertThat(replayed).isEqualTo(workload.size());
        assertThat(run1.trades).isNotEmpty();
        assertThat(run2.trades).isEqualTo(run1.trades);          // identical trades (incl. ids & ts)
        // identical resulting book
        assertThat(engine2.book().bestBidPrice()).isEqualTo(engine1.book().bestBidPrice());
        assertThat(engine2.book().bestBidQuantity()).isEqualTo(engine1.book().bestBidQuantity());
        assertThat(engine2.book().bestAskPrice()).isEqualTo(engine1.book().bestAskPrice());
        assertThat(engine2.book().bestAskQuantity()).isEqualTo(engine1.book().bestAskQuantity());
        assertThat(engine2.book().restingOrderCount()).isEqualTo(engine1.book().restingOrderCount());
    }
}
