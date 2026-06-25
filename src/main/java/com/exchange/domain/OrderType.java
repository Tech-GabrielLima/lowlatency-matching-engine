package com.exchange.domain;

public enum OrderType {
    LIMIT,    // rests in the book at its price if not fully matched
    MARKET    // matches against the best available prices; never rests
}
