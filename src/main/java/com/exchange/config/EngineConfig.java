package com.exchange.config;

import com.exchange.engine.MatchingEngine;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class EngineConfig {

    /** The matching engine is a plain (Spring-agnostic) object; exactly one
     * instance, only ever driven by the single matching thread. */
    @Bean
    public MatchingEngine matchingEngine() {
        return new MatchingEngine();
    }
}
