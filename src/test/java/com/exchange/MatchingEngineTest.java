package com.exchange;

import com.exchange.domain.Command;
import com.exchange.domain.ExecStatus;
import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Order;
import com.exchange.domain.OrderType;
import com.exchange.domain.Side;
import com.exchange.domain.Trade;
import com.exchange.engine.EngineOutput;
import com.exchange.engine.MatchingEngine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Correctness of the matching rules: price-time priority, partial fills,
 * market vs limit, cancellation. Pure engine, no Spring. */
class MatchingEngineTest {

    static final class Collector implements EngineOutput {
        final List<Trade> trades = new ArrayList<>();
        final List<ExecutionReport> reports = new ArrayList<>();
        public void onTrade(Trade t) { trades.add(t); }
        public void onReport(ExecutionReport r) { reports.add(r); }
    }

    private final MatchingEngine engine = new MatchingEngine();
    private final Collector out = new Collector();

    private Command limit(long id, Side side, long price, long qty) {
        return new Command.NewOrder(new Order(id, side, OrderType.LIMIT, price, qty, id, id));
    }

    private Command market(long id, Side side, long qty) {
        return new Command.NewOrder(new Order(id, side, OrderType.MARKET, 0, qty, id, id));
    }

    @Test
    void unmatched_limit_order_rests_in_the_book() {
        engine.process(limit(1, Side.BUY, 100, 5), out);
        assertThat(out.trades).isEmpty();
        assertThat(out.reports).hasSize(1);
        assertThat(out.reports.get(0).status()).isEqualTo(ExecStatus.ACCEPTED);
        assertThat(engine.book().bestBidPrice()).isEqualTo(100);
        assertThat(engine.book().bestBidQuantity()).isEqualTo(5);
    }

    @Test
    void crossing_order_trades_at_the_resting_price() {
        engine.process(limit(1, Side.SELL, 100, 5), out);
        engine.process(limit(2, Side.BUY, 105, 3), out);   // buyer willing to pay 105
        assertThat(out.trades).hasSize(1);
        Trade t = out.trades.get(0);
        assertThat(t.price()).isEqualTo(100);              // price improvement to the taker
        assertThat(t.quantity()).isEqualTo(3);
        assertThat(t.makerOrderId()).isEqualTo(1);
        assertThat(t.takerOrderId()).isEqualTo(2);
        assertThat(engine.book().bestAskQuantity()).isEqualTo(2);
    }

    @Test
    void time_priority_within_a_price_level_is_fifo() {
        engine.process(limit(1, Side.BUY, 100, 5), out);   // first
        engine.process(limit(2, Side.BUY, 100, 5), out);   // second, same price
        engine.process(limit(3, Side.SELL, 100, 7), out);  // sweeps
        assertThat(out.trades).hasSize(2);
        assertThat(out.trades.get(0).makerOrderId()).isEqualTo(1);  // earliest first
        assertThat(out.trades.get(0).quantity()).isEqualTo(5);
        assertThat(out.trades.get(1).makerOrderId()).isEqualTo(2);
        assertThat(out.trades.get(1).quantity()).isEqualTo(2);
    }

    @Test
    void price_priority_best_price_matches_first() {
        engine.process(limit(1, Side.BUY, 100, 5), out);
        engine.process(limit(2, Side.BUY, 101, 5), out);   // better bid
        engine.process(limit(3, Side.SELL, 100, 3), out);
        assertThat(out.trades.get(0).makerOrderId()).isEqualTo(2);  // 101 matched first
        assertThat(out.trades.get(0).price()).isEqualTo(101);
    }

    @Test
    void taker_remainder_rests_after_partial_fill() {
        engine.process(limit(1, Side.SELL, 100, 3), out);
        engine.process(limit(2, Side.BUY, 100, 5), out);   // buys 3, rests 2
        assertThat(out.trades).hasSize(1);
        ExecutionReport takerReport = out.reports.get(out.reports.size() - 1);
        assertThat(takerReport.orderId()).isEqualTo(2);
        assertThat(takerReport.status()).isEqualTo(ExecStatus.PARTIALLY_FILLED);
        assertThat(takerReport.remainingQuantity()).isEqualTo(2);
        assertThat(engine.book().bestBidQuantity()).isEqualTo(2);
    }

    @Test
    void market_order_sweeps_levels_and_drops_remainder() {
        engine.process(limit(1, Side.SELL, 100, 2), out);
        engine.process(limit(2, Side.SELL, 101, 2), out);
        engine.process(market(3, Side.BUY, 5), out);       // takes 2@100 + 2@101, 1 unfilled
        assertThat(out.trades).hasSize(2);
        assertThat(out.trades.get(0).price()).isEqualTo(100);
        assertThat(out.trades.get(1).price()).isEqualTo(101);
        ExecutionReport last = out.reports.get(out.reports.size() - 1);
        assertThat(last.status()).isEqualTo(ExecStatus.PARTIALLY_FILLED);
        assertThat(last.remainingQuantity()).isEqualTo(1);   // remainder NOT rested
        assertThat(engine.book().bestAskPrice()).isZero();   // book empty
    }

    @Test
    void market_order_with_no_liquidity_is_cancelled() {
        engine.process(market(1, Side.BUY, 5), out);
        assertThat(out.trades).isEmpty();
        assertThat(out.reports.get(0).status()).isEqualTo(ExecStatus.CANCELLED);
    }

    @Test
    void cancelled_order_no_longer_matches() {
        engine.process(limit(1, Side.BUY, 100, 5), out);
        engine.process(new Command.CancelOrder(1, 2, 2), out);
        engine.process(limit(3, Side.SELL, 100, 5), out);   // should NOT match the cancelled bid
        assertThat(out.trades).isEmpty();
        assertThat(out.reports).anyMatch(r -> r.status() == ExecStatus.CANCELLED && r.orderId() == 1);
        assertThat(engine.book().bestBidPrice()).isZero();
    }

    @Test
    void cancelling_unknown_order_is_rejected() {
        engine.process(new Command.CancelOrder(999, 1, 1), out);
        assertThat(out.reports.get(0).status()).isEqualTo(ExecStatus.REJECTED);
    }
}
