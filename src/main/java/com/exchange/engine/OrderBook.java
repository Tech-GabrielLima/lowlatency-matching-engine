package com.exchange.engine;

import com.exchange.domain.BookSnapshot;
import com.exchange.domain.Side;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * In-memory order book. Bids are a TreeMap ordered high→low and asks low→high,
 * so the best price is always {@code firstEntry()} (O(1)); each price level is a
 * FIFO queue (price-time priority). An id→order index makes cancel O(1). No
 * database is anywhere near this — it is pure memory, touched by one thread.
 */
public final class OrderBook {

    private final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Collections.reverseOrder());
    private final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
    private final Map<Long, RestingOrder> byId = new HashMap<>();

    private TreeMap<Long, PriceLevel> side(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    PriceLevel bestBid() {
        return bids.isEmpty() ? null : bids.firstEntry().getValue();
    }

    PriceLevel bestAsk() {
        return asks.isEmpty() ? null : asks.firstEntry().getValue();
    }

    void addResting(RestingOrder o) {
        PriceLevel level = side(o.side).computeIfAbsent(o.price, PriceLevel::new);
        level.queue.addLast(o);
        level.activeQuantity += o.remaining;
        byId.put(o.id, o);
    }

    /** Lazy cancel: mark dead and drop from the index; matcher skips it later. */
    RestingOrder cancel(long orderId) {
        RestingOrder o = byId.remove(orderId);
        if (o == null || !o.active) {
            return null;
        }
        o.active = false;
        PriceLevel level = side(o.side).get(o.price);
        if (level != null) {
            level.activeQuantity -= o.remaining;
        }
        return o;
    }

    void removeLevelIfEmpty(Side side, PriceLevel level) {
        if (level.isEmpty()) {
            side(side).remove(level.price);
        }
    }

    void onFilled(long orderId) {
        byId.remove(orderId);
    }

    // --- market data (top of book) ---------------------------------------
    public long bestBidPrice() {
        PriceLevel l = bestBid();
        return l == null ? 0 : l.price;
    }

    public long bestBidQuantity() {
        PriceLevel l = bestBid();
        return l == null ? 0 : l.activeQuantity;
    }

    public long bestAskPrice() {
        PriceLevel l = bestAsk();
        return l == null ? 0 : l.price;
    }

    public long bestAskQuantity() {
        PriceLevel l = bestAsk();
        return l == null ? 0 : l.activeQuantity;
    }

    public int restingOrderCount() {
        return byId.size();
    }

    /** Top-of-book snapshot. Call only from the matching thread. */
    public BookSnapshot snapshot() {
        return new BookSnapshot(bestBidPrice(), bestBidQuantity(), bestAskPrice(), bestAskQuantity());
    }
}
