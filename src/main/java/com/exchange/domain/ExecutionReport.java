package com.exchange.domain;

/** Acknowledgement / state change for an order, streamed back to the client. */
public record ExecutionReport(long orderId, ExecStatus status, long lastQuantity, long lastPrice,
                              long filledQuantity, long remainingQuantity, long sequence) {

    public static ExecutionReport rejected(long orderId, long sequence) {
        return new ExecutionReport(orderId, ExecStatus.REJECTED, 0, 0, 0, 0, sequence);
    }

    public static ExecutionReport busy(long orderId) {
        return new ExecutionReport(orderId, ExecStatus.BUSY, 0, 0, 0, 0, -1);
    }
}
