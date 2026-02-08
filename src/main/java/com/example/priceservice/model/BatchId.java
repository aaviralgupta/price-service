package com.example.priceservice.model;

import java.util.UUID;

/**
 * Identifier for a batch. Immutable value object.
 * Created as a record for simplicity. Validation ensures non-null.
 */
public record BatchId(UUID id) {
    public BatchId {
        if (id == null) throw new IllegalArgumentException("ID cannot be null");
    }
}
