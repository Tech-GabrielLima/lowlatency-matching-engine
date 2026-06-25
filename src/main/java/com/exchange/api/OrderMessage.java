package com.exchange.api;

import com.exchange.domain.OrderType;
import com.exchange.domain.Side;

/**
 * Inbound WebSocket / REST message. {@code action} is NEW (default) or CANCEL.
 * Prices and quantities are integer ticks/units.
 */
public record OrderMessage(String action, Side side, OrderType type,
                           Long price, Long quantity, Long orderId) {

    public boolean isCancel() {
        return "CANCEL".equalsIgnoreCase(action);
    }
}
