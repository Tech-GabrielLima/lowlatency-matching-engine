package com.exchange.domain;

/**
 * An immutable incoming order. {@code price} is in integer ticks (e.g. cents) —
 * never floating point. {@code sequence} is assigned monotonically at ingest and
 * is what gives time priority (and makes replay deterministic). For MARKET
 * orders the price is ignored.
 */
public record Order(long id, Side side, OrderType type, long price, long quantity,
                    long sequence, long tsReceivedNanos) {

    public Order {
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive");
        }
        if (type == OrderType.LIMIT && price <= 0) {
            throw new IllegalArgumentException("limit order needs a positive price");
        }
    }

    public boolean isLimit() {
        return type == OrderType.LIMIT;
    }
}
