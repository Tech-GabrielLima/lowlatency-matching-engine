package com.exchange.api;

import com.exchange.disruptor.MatchingService;
import com.exchange.domain.OrderType;
import com.exchange.domain.Side;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Convenience REST ingest (the WebSocket is the primary path). Submitting is
 * fire-and-forget into the ring; the execution report arrives asynchronously on
 * the market-data stream. A full ring returns 503 (backpressure), not an OOM.
 */
@RestController
@RequestMapping("/orders")
public class OrderController {

    public record NewOrderRequest(Side side, OrderType type, long price, long quantity) {
    }

    private final MatchingService matching;

    public OrderController(MatchingService matching) {
        this.matching = matching;
    }

    @PostMapping
    public ResponseEntity<?> submit(@RequestBody NewOrderRequest req) {
        long id = matching.submitNewOrder(req.side(),
                req.type() == null ? OrderType.LIMIT : req.type(), req.price(), req.quantity());
        if (id < 0) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("status", "BUSY", "reason", "ingest ring full"));
        }
        return ResponseEntity.accepted().body(Map.of("orderId", id, "status", "ACCEPTED_FOR_MATCHING"));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<?> cancel(@PathVariable long id) {
        boolean ok = matching.submitCancel(id);
        return ok ? ResponseEntity.accepted().body(Map.of("orderId", id, "status", "CANCEL_REQUESTED"))
                : ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("status", "BUSY"));
    }
}
