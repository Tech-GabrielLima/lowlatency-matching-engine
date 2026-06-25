package com.exchange.marketdata;

import com.exchange.domain.BookSnapshot;
import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Trade;

/**
 * What gets streamed to clients over the WebSocket: trades (market data),
 * execution reports (confirmations) and top-of-book snapshots. {@code type}
 * tags the payload so the client can dispatch.
 */
public record OutputEvent(String type, Trade trade, ExecutionReport report, BookSnapshot book) {

    public static OutputEvent trade(Trade t) {
        return new OutputEvent("TRADE", t, null, null);
    }

    public static OutputEvent report(ExecutionReport r) {
        return new OutputEvent("REPORT", null, r, null);
    }

    public static OutputEvent book(BookSnapshot b) {
        return new OutputEvent("BOOK", null, null, b);
    }
}
