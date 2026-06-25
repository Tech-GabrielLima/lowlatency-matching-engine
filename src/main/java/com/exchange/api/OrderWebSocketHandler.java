package com.exchange.api;

import com.exchange.disruptor.MatchingService;
import com.exchange.domain.OrderType;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * WebSocket endpoint (/ws/orders). Inbound: order/cancel messages are published
 * to the ring (non-blocking). Outbound: every client receives the live stream of
 * trades, execution reports and top-of-book snapshots. Ingest and egress are
 * fully reactive; matching happens on the single writer in between.
 */
@Component
public class OrderWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderWebSocketHandler.class);

    private final MatchingService matching;
    private final ObjectMapper mapper;

    public OrderWebSocketHandler(MatchingService matching, ObjectMapper mapper) {
        this.matching = matching;
        this.mapper = mapper;
    }

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        Flux<WebSocketMessage> outbound = matching.marketData().stream()
                .map(this::toJson)
                .map(session::textMessage);

        Mono<Void> inbound = session.receive()
                .doOnNext(msg -> ingest(msg.getPayloadAsText()))
                .then();

        return session.send(outbound).and(inbound);
    }

    private void ingest(String payload) {
        try {
            OrderMessage m = mapper.readValue(payload, OrderMessage.class);
            if (m.isCancel()) {
                matching.submitCancel(m.orderId());
            } else {
                long qty = m.quantity() == null ? 0 : m.quantity();
                long price = m.price() == null ? 0 : m.price();
                long id = matching.submitNewOrder(m.side(),
                        m.type() == null ? OrderType.LIMIT : m.type(), price, qty);
                if (id < 0) {
                    log.debug("backpressure: order rejected (ring full)");
                }
            }
        } catch (Exception e) {
            log.debug("ignoring malformed inbound message: {}", e.getMessage());
        }
    }

    private String toJson(Object o) {
        try {
            return mapper.writeValueAsString(o);
        } catch (Exception e) {
            return "{}";
        }
    }
}
