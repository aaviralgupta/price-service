package com.example.priceservice.model;

import java.time.Instant;

/**
 * Immutable representation of a price data point.
 * @param id      The instrument/ticker identifier.
 * @param asOf    The timestamp when the price was determined.
 * @param payload The flexible price data (Generics or Object could be used; Object chosen for maximum flexibility).
 */
public record PriceRecord(String id, Instant asOf, Object payload) {
    public PriceRecord {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("ID cannot be null or empty");
        if (asOf == null) throw new IllegalArgumentException("asOf date cannot be null");
    }
}