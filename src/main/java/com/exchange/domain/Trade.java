package com.exchange.domain;

/**
 * An execution: the taker (incoming) order matched the maker (resting) order.
 * Trades print at the maker's resting price (price improvement accrues to the
 * taker), the standard price-time-priority rule.
 */
public record Trade(long tradeId, long price, long quantity,
                    long makerOrderId, long takerOrderId, Side takerSide, long tsNanos) {
}
