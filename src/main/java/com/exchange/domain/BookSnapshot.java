package com.exchange.domain;

/** Top-of-book market data: best bid/ask price and size. */
public record BookSnapshot(long bestBidPrice, long bestBidQuantity,
                           long bestAskPrice, long bestAskQuantity) {
}
