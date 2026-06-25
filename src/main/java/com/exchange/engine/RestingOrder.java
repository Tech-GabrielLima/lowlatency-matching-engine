package com.exchange.engine;

import com.exchange.domain.Side;

/**
 * A live order resting in the book. Mutable (remaining shrinks as it fills) and
 * only ever touched by the single matching thread, so no synchronization.
 * Cancellation is lazy: {@code active=false} marks it dead and the matcher skips
 * it when it reaches the front of the queue — O(1) cancel, no mid-deque removal.
 */
final class RestingOrder {
    final long id;
    final Side side;
    final long price;
    final long sequence;
    final long originalQuantity;
    long remaining;
    boolean active = true;

    RestingOrder(long id, Side side, long price, long quantity, long sequence) {
        this.id = id;
        this.side = side;
        this.price = price;
        this.originalQuantity = quantity;
        this.remaining = quantity;
        this.sequence = sequence;
    }
}
