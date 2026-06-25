package com.exchange.engine;

import java.util.ArrayDeque;

/**
 * All resting orders at one price, in strict time priority (FIFO). {@code
 * activeQuantity} tracks the live size for market data; the queue may still hold
 * lazily-cancelled orders that the matcher discards on the way past.
 */
final class PriceLevel {
    final long price;
    final ArrayDeque<RestingOrder> queue = new ArrayDeque<>();
    long activeQuantity;

    PriceLevel(long price) {
        this.price = price;
    }

    boolean isEmpty() {
        return queue.isEmpty();
    }
}
