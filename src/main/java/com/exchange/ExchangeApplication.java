package com.exchange;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Low-latency order-matching engine.
 *
 * <p>Reactive WebFlux ingest → bounded ring buffer → a SINGLE matching thread
 * (LMAX single-writer principle: no locks, predictable microsecond latency) →
 * trades streamed back over WebSocket. A parallel thread journals every command
 * off the hot path so state can be rebuilt deterministically by replay.
 */
@SpringBootApplication
public class ExchangeApplication {
    public static void main(String[] args) {
        SpringApplication.run(ExchangeApplication.class, args);
    }
}
