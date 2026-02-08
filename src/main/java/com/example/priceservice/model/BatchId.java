package com.example.priceservice.model;

/**
 * Identifier for a batch. Immutable value object.
 * Created as a record for simplicity. Validation ensures non-null and non-empty ID.
 */
public record BatchId(String id) {
    public BatchId {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("ID cannot be null or empty");
    }
}
