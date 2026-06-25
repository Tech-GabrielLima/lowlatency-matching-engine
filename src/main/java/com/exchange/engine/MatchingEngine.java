package com.exchange.engine;

import com.exchange.domain.Command;
import com.exchange.domain.ExecStatus;
import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Order;
import com.exchange.domain.Side;
import com.exchange.domain.Trade;

/**
 * The single-writer matching core. It is plain, allocation-light, single-threaded
 * Java — NO locks, NO synchronization — because exactly one thread (the Disruptor
 * consumer) ever calls {@link #process}. That is the whole trick: serialise on a
 * ring buffer instead of fighting over locks, and the hot path becomes branch-
 * predictable and cache-friendly.
 *
 * Matching is price-time priority; trades print at the resting (maker) price.
 * Output is pushed to {@link EngineOutput}. Given the same command stream it
 * produces the exact same trades (trade timestamps come from the input, not the
 * wall clock), which is what makes replay and audit possible.
 */
public final class MatchingEngine {

    private final OrderBook book = new OrderBook();
    private long tradeSeq = 0;

    public OrderBook book() {
        return book;
    }

    public void process(Command command, EngineOutput out) {
        switch (command) {
            case Command.NewOrder n -> handleNew(n.order(), out);
            case Command.CancelOrder c -> handleCancel(c, out);
        }
    }

    private void handleNew(Order order, EngineOutput out) {
        final Side taker = order.side();
        final Side makerSide = taker.opposite();
        long remaining = order.quantity();
        long filled = 0;
        long lastPrice = 0;

        while (remaining > 0) {
            PriceLevel best = (taker == Side.BUY) ? book.bestAsk() : book.bestBid();
            if (best == null) {
                break;                                  // empty opposite side
            }
            // discard lazily-cancelled orders at the front
            RestingOrder maker = best.queue.peekFirst();
            while (maker != null && !maker.active) {
                best.queue.pollFirst();
                maker = best.queue.peekFirst();
            }
            if (maker == null) {
                book.removeLevelIfEmpty(makerSide, best);
                continue;                               // re-fetch next best level
            }
            // price test (a market order always crosses)
            if (order.isLimit() && !crosses(taker, order.price(), best.price)) {
                break;
            }

            long qty = Math.min(remaining, maker.remaining);
            long tradePrice = maker.price;
            out.onTrade(new Trade(++tradeSeq, tradePrice, qty, maker.id, order.id(), taker,
                    order.tsReceivedNanos()));

            maker.remaining -= qty;
            best.activeQuantity -= qty;
            remaining -= qty;
            filled += qty;
            lastPrice = tradePrice;

            if (maker.remaining == 0) {
                best.queue.pollFirst();
                book.onFilled(maker.id);
                out.onReport(new ExecutionReport(maker.id, ExecStatus.FILLED, qty, tradePrice,
                        maker.originalQuantity, 0, maker.sequence));
                book.removeLevelIfEmpty(makerSide, best);
            } else {
                out.onReport(new ExecutionReport(maker.id, ExecStatus.PARTIALLY_FILLED, qty, tradePrice,
                        maker.originalQuantity - maker.remaining, maker.remaining, maker.sequence));
            }
        }

        // finalise the taker
        if (remaining > 0 && order.isLimit()) {
            book.addResting(new RestingOrder(order.id(), order.side(), order.price(), remaining,
                    order.sequence()));
            out.onReport(new ExecutionReport(order.id(),
                    filled > 0 ? ExecStatus.PARTIALLY_FILLED : ExecStatus.ACCEPTED,
                    filled, lastPrice, filled, remaining, order.sequence()));
        } else if (remaining > 0) {                     // market order: drop the remainder
            out.onReport(new ExecutionReport(order.id(),
                    filled > 0 ? ExecStatus.PARTIALLY_FILLED : ExecStatus.CANCELLED,
                    filled, lastPrice, filled, remaining, order.sequence()));
        } else {
            out.onReport(new ExecutionReport(order.id(), ExecStatus.FILLED, filled, lastPrice,
                    filled, 0, order.sequence()));
        }
    }

    private void handleCancel(Command.CancelOrder c, EngineOutput out) {
        RestingOrder o = book.cancel(c.orderId());
        if (o == null) {
            out.onReport(ExecutionReport.rejected(c.orderId(), c.sequence()));
        } else {
            out.onReport(new ExecutionReport(o.id, ExecStatus.CANCELLED, 0, 0,
                    o.originalQuantity - o.remaining, o.remaining, c.sequence()));
        }
    }

    private static boolean crosses(Side taker, long takerPrice, long makerPrice) {
        return taker == Side.BUY ? takerPrice >= makerPrice : takerPrice <= makerPrice;
    }
}
