package com.example.priceservice;

import com.example.priceservice.model.BatchId;
import com.example.priceservice.model.PriceRecord;

import java.util.Collection;
import java.util.Set;

public interface PriceService {

    // --- Producer API ---

    /**
     * Initiates a new upload batch.
     * @return A unique batch identifier.
     */
    BatchId startBatch();

    /**
     * Uploads a chunk of records to a specific batch.
     * This method is thread-safe and can be called in parallel for the same batchId.
     *
     * @param batchId The batch identifier.
     * @param records The collection of records to upload.
     * @throws IllegalArgumentException if batchId is invalid or batch is not active.
     */
    void uploadChunk(BatchId batchId, Collection<PriceRecord> records);

    /**
     * Atomically commits the batch. All prices become visible to consumers immediately.
     *
     * @param batchId The batch identifier.
     * @throws IllegalArgumentException if batchId is invalid.
     */
    void completeBatch(BatchId batchId);

    /**
     * Discards a batch and all its uploaded records.
     *
     * @param batchId The batch identifier.
     */
    void cancelBatch(BatchId batchId);

    // --- Consumer API ---

    /**
     * Retrieves the last known price for the requested instrument IDs.
     * Only returns data from completed batches.
     *
     * @param instrumentIds The list of IDs to query.
     * @return A collection of the latest PriceRecords found. IDs not found are omitted.
     */
    Collection<PriceRecord> getPrices(Set<String> instrumentIds);
}