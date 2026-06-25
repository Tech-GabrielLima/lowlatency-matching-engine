package com.exchange.engine;

import com.exchange.domain.ExecutionReport;
import com.exchange.domain.Trade;

/**
 * Sink for what the matching engine produces. Implementations run on the single
 * matching thread, so they must be cheap and non-blocking (hand off to a queue /
 * reactive sink; never do I/O here).
 */
public interface EngineOutput {
    void onTrade(Trade trade);

    void onReport(ExecutionReport report);

    EngineOutput NOOP = new EngineOutput() {
        public void onTrade(Trade trade) { }
        public void onReport(ExecutionReport report) { }
    };
}
