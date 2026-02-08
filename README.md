# Price Service

An in-memory price store that supports batch uploads with atomic visibility and
concurrent reads. Producers upload price records in chunks, then commit the
batch to make the entire update visible at once.

## Design Approaches And Decisions

- Batch-first ingestion: producers call `startBatch`, upload one or more chunks,
  then `completeBatch` to publish the batch atomically. Consumers only see data
  from completed batches.
- Two-phase storage: staged batch data lives in a concurrent staging area;
  committed data lives in a separate store that is the sole source of truth.
- Atomic visibility: a `ReentrantReadWriteLock` allows concurrent reads while
  guaranteeing that `completeBatch` publishes the whole batch in a single,
  exclusive write section.
- Deterministic updates: for any instrument ID, the record with the latest
  `asOf` timestamp wins. This is applied during both staging (dedupe within a
  batch) and commit (merge into the committed store).
- Immutability and validation: `record` types keep price data immutable and
  validate required fields up front.
- Simplicity over persistence: the implementation is deliberately in-memory to
  emphasize concurrency and atomicity mechanics. No external dependencies or
  storage systems are required.

## Technologies Used

- Java 17 (records, standard concurrency primitives)
- Maven (build and dependency management)
- JUnit 5 (unit and concurrency tests)
- `ConcurrentHashMap` and `ReentrantReadWriteLock` for thread safety

## Quick Start

```bash
mvn test
```

## Project Structure

- `src/main/java/com/example/priceservice/service/PriceService.java` defines the
  producer and consumer APIs.
- `src/main/java/com/example/priceservice/service/impl/InMemoryPriceService.java`
  provides the in-memory implementation and concurrency design.
- `src/main/java/com/example/priceservice/model/PriceRecord.java` is the immutable
  data model.
- `src/test/java/com/example/priceservice/InMemoryPriceServiceTest.java` covers
  batch flow, isolation, cancellation, timestamp precedence, and atomicity.

## Notes And Limitations

- Data is not persisted. Restarting the process loses all prices.
- The API is currently in-process only; there is no network or REST layer.
