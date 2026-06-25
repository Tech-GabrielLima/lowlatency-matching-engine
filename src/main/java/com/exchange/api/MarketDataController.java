package com.exchange.api;

import com.exchange.disruptor.MatchingService;
import com.exchange.domain.BookSnapshot;
import com.exchange.marketdata.OutputEvent;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.util.Map;

/** Read-only market data: top-of-book snapshot, a Server-Sent-Events stream of
 * trades/reports (for non-WebSocket clients), and basic stats. */
@RestController
public class MarketDataController {

    private final MatchingService matching;

    public MarketDataController(MatchingService matching) {
        this.matching = matching;
    }

    @GetMapping("/book")
    public BookSnapshot book() {
        return matching.marketData().latest();   // volatile snapshot, safe to read
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<OutputEvent> stream() {
        return matching.marketData().stream();
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of("journaledCommands", matching.journaledCount());
    }
}
