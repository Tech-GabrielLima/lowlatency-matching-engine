package com.exchange.domain;

public enum ExecStatus {
    ACCEPTED,           // limit order rested in the book (no immediate fill)
    PARTIALLY_FILLED,   // some quantity matched, remainder rested (limit) or cancelled (market)
    FILLED,             // fully matched
    CANCELLED,          // cancelled by request, or market order with unfilled remainder
    REJECTED,           // invalid (e.g. unknown order on cancel)
    BUSY                // backpressure: ingest ring full, client should retry
}
