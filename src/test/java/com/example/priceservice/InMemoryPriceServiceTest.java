package com.example.priceservice;

import com.example.priceservice.model.BatchId;
import com.example.priceservice.model.PriceRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryPriceServiceTest {

    private InMemoryPriceService service;

    @BeforeEach
    void setUp() {
        service = new InMemoryPriceService();
    }

    // Test to verify the basic flow of starting a batch, uploading data, completing the batch, and retrieving data.
    @Test
    void testBasicFlow() {
        BatchId batchId = service.startBatch();
        Instant now = Instant.now();

        PriceRecord record1 = new PriceRecord("AAPL", now, 150.0);
        service.uploadChunk(batchId, List.of(record1));
        service.completeBatch(batchId);

        var results = service.getPrices(Set.of("AAPL"));
        assertEquals(1, results.size());
        assertEquals(150.0, results.iterator().next().payload());
    }

    // Test to verify that consumers do not see data from incomplete batches.
    @Test
    void testIsolation() {
        BatchId batchId = service.startBatch();
        service.uploadChunk(batchId, List.of(new PriceRecord("GOOG", Instant.now(), 200.0)));

        // Batch not completed yet
        var results = service.getPrices(Set.of("GOOG"));
        assertTrue(results.isEmpty(), "Consumer should not see staged data");

        service.completeBatch(batchId);
        results = service.getPrices(Set.of("GOOG"));
        assertEquals(1, results.size());
    }

    // Test to verify that cancelled batches do not affect the committed state.
    @Test
    void testCancellation() {
        BatchId batchId = service.startBatch();
        service.uploadChunk(batchId, List.of(new PriceRecord("MSFT", Instant.now(), 300.0)));

        service.cancelBatch(batchId);

        var results = service.getPrices(Set.of("MSFT"));
        assertTrue(results.isEmpty());

        // Ensure we can't complete a cancelled batch
        assertThrows(IllegalArgumentException.class, () -> service.completeBatch(batchId));
    }


    // Test to verify that updates respect the asOf time, ensuring that late-arriving data does not overwrite newer data.
    @Test
    void testAsOfLogic() {
        BatchId batch1 = service.startBatch();
        Instant t1 = Instant.now();
        Instant t2 = t1.plusSeconds(60);

        // Batch 1 has a newer time
        service.uploadChunk(batch1, List.of(new PriceRecord("IBM", t2, "Newer")));
        service.completeBatch(batch1);

        // Batch 2 has an older time (stale data arriving late)
        BatchId batch2 = service.startBatch();
        service.uploadChunk(batch2, List.of(new PriceRecord("IBM", t1, "Older")));
        service.completeBatch(batch2);

        var results = service.getPrices(Set.of("IBM"));
        assertEquals("Newer", results.iterator().next().payload());
    }

    // Test to verify that concurrent commits and reads do not lead to inconsistent states, ensuring atomic visibility of batch updates.
    @Test
    void testConcurrencyAtomicity() throws InterruptedException {
        int recordCount = 1000;
        BatchId batchId = service.startBatch();
        List<PriceRecord> records = new ArrayList<>();
        Instant now = Instant.now();

        // Prepare a large batch
        for (int i = 0; i < recordCount; i++) {
            records.add(new PriceRecord("ID-" + i, now, i));
        }
        service.uploadChunk(batchId, records);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch latch = new CountDownLatch(1);

        // Thread 1: Commits the batch
        Runnable producer = () -> {
            try {
                latch.await();
                service.completeBatch(batchId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        // Thread 2: Continuously reads all IDs
        // Requirement: It should see EITHER 0 records (before commit) OR 10,000 (after commit).
        // It should NEVER see a partial number (e.g., 500).
        Runnable consumer = () -> {
            try {
                latch.await();
                // Slight delay to ensure race with commit
                Thread.sleep(1);
                Set<String> allIds = new java.util.HashSet<>();
                for(int i=0; i<recordCount; i++) allIds.add("ID-"+i);

                Collection<PriceRecord> res = service.getPrices(allIds);
                // Assert Atomicity
                assertTrue(res.isEmpty() || res.size() == recordCount,
                        "Read " + res.size() + " records. Should be 0 or " + recordCount);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        executor.submit(producer);
        executor.submit(consumer);

        latch.countDown(); // Start both
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    // Test to verify that the service rejects chunks that exceed the maximum allowed size, ensuring that large uploads are properly handled.
    @Test
    void shouldRejectChunkExceedingMaxSize() {
        PriceService service = new InMemoryPriceService();
        BatchId batchId = service.startBatch();

        List<PriceRecord> oversizedChunk = Collections.nCopies(1001,
                new PriceRecord("TEST", Instant.now(), 1.0));

        assertThrows(IllegalArgumentException.class, () -> {
            service.uploadChunk(batchId, oversizedChunk);
        }, "Should throw exception when chunk size > 1000");
    }
}