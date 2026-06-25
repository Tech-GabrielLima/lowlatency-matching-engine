package com.exchange.domain;

/**
 * A command fed to the single-writer matching engine. The ordered stream of
 * commands is the ground truth: replaying it through a fresh engine reproduces
 * the exact same book and trades (determinism).
 */
public sealed interface Command permits Command.NewOrder, Command.CancelOrder {

    long sequence();

    long tsReceivedNanos();

    record NewOrder(Order order) implements Command {
        public long sequence() {
            return order.sequence();
        }

        public long tsReceivedNanos() {
            return order.tsReceivedNanos();
        }
    }

    record CancelOrder(long orderId, long sequence, long tsReceivedNanos) implements Command {
    }
}
