package com.example.priceservice;

import com.example.priceservice.model.BatchId;
import com.example.priceservice.model.PriceRecord;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * In-memory implementation of the PriceService.
 *
 * Design Decisions:
 * 1. Concurrency: Uses ReentrantReadWriteLock.
 * - Read Lock: Used by consumers (getPrices). Allows multiple concurrent readers.
 * - Write Lock: Used ONLY during completeBatch. Ensures atomicity so readers don't see partial batch updates.
 *
 * 2. Storage:
 * - Main Store: HashMap (Guarded by Lock). Holds the committed "source of truth".
 * - Staging: ConcurrentHashMap. Holds data for in-flight batches.
 *
 * 3. Batch Isolation:
 * - Batches are accumulated in a staging area (pendingBatches).
 * - Consumers only read from Main Store, ensuring they never see incomplete data.
 */
public class InMemoryPriceService implements PriceService {

    // Main storage for committed prices.
    // Guarded by: readWriteLock
    private final Map<String, PriceRecord> committedPrices = new HashMap<>();

    // Staging area for active batches.
    private final Map<BatchId, Batch> pendingBatches = new ConcurrentHashMap<>();

    // Lock to manage access between Commits (Writers) and Consumers (Readers)
    private final ReadWriteLock readWriteLock = new ReentrantReadWriteLock();
    private final Lock readLock = readWriteLock.readLock();
    private final Lock writeLock = readWriteLock.writeLock();

    private static final int MAX_CHUNK_SIZE = 1000;

    /* --- Producer Implementation --- */

    @Override
    public BatchId startBatch() {
        BatchId batchId = new BatchId(UUID.randomUUID());
        pendingBatches.put(batchId, new Batch(batchId));
        return batchId;
    }

    @Override
    public void uploadChunk(BatchId batchId, Collection<PriceRecord> records) {

        if (records == null || records.isEmpty()) {
            throw new IllegalArgumentException("Chunk cannot be null or empty.");
        }

        if (records.size() > MAX_CHUNK_SIZE) {
            throw new IllegalArgumentException(
                    String.format("Chunk size exceeds limit. Max: %d, Received: %d",
                            MAX_CHUNK_SIZE, records.size())
            );
        }

        Batch batch = pendingBatches.get(batchId);
        if (batch == null) {
            throw new IllegalStateException("Batch not found or already closed: " + batchId);
        }

        batch.addRecords(records);
    }

    @Override
    public void completeBatch(BatchId batchId) {
        Batch batch = pendingBatches.remove(batchId); // Remove first to prevent further uploads
        if (batch == null) {
            throw new IllegalArgumentException("Batch ID not found: " + batchId);
        }

        // Critical Section: Apply updates atomically
        writeLock.lock();
        try {
            for (PriceRecord newRecord : batch.getRecords()) {
                committedPrices.merge(newRecord.id(), newRecord, (existing, replacement) -> {
                    // Business Logic: "Last value is determined by the asOf time"
                    return replacement.asOf().isAfter(existing.asOf()) ? replacement : existing;
                });
            }
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void cancelBatch(BatchId batchId) {
        // Simply remove the batch from pending. No lock needed as it doesn't touch main store.
        pendingBatches.remove(batchId);
    }

    // --- Consumer Implementation ---

    @Override
    public Collection<PriceRecord> getPrices(Set<String> instrumentIds) {
        List<PriceRecord> results = new ArrayList<>(instrumentIds.size());

        readLock.lock();
        try {
            for (String id : instrumentIds) {
                PriceRecord record = committedPrices.get(id);
                if (record != null) {
                    results.add(record);
                }
            }
        } finally {
            readLock.unlock();
        }
        return results;
    }

    // --- Internal Helper Class ---

    /**
     * Represents an active batch.
     * Uses ConcurrentHashMap to handle parallel chunks from the producer.
     */
    private static class Batch {

        private final BatchId id;
        // We use a Map to handle deduplication within the batch itself efficiently.
        private final Map<String, PriceRecord> stagedData = new ConcurrentHashMap<>();

        Batch(BatchId id) {
            this.id = id;
        }

        void addRecords(Collection<PriceRecord> records) {
            for (PriceRecord record : records) {
                // If a producer sends the same ID twice in one batch, we keep the latest one.
                stagedData.merge(record.id(), record, (existing, replacement) ->
                        replacement.asOf().isAfter(existing.asOf()) ? replacement : existing
                );
            }
        }

        Collection<PriceRecord> getRecords() {
            return stagedData.values();
        }

        public BatchId getId() {
            return id;
        }
    }
}