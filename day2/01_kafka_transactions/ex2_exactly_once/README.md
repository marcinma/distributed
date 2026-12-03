# 01_kafka_transactions / ex2 – Exactly-once processing with Kafka transactions

**Goal:** `library-service` reads a request, writes a result and then commits the request offset.
If it crashes **between** "write result" and "commit offset", the request is read again and a second
result is written (ex1 made that harmless, but it is still a duplicate in the topic).
With a **Kafka transaction** the result records and the consumer offsets are committed **together**:
either both happen or none. This is Kafka's *exactly-once* (read → process → write).

Time: about 45 minutes. Start from your ex1 result or `../ex1_idempotent/solution`.

## How it works

```
beginTransaction
   send(result 1) send(result 2) ...          -> written to borrow-results, but marked "uncommitted"
   sendOffsetsToTransaction(batch offsets)    -> consumer offsets are part of the transaction
commitTransaction                              -> results visible + offsets moved, atomically
   (or abortTransaction                        -> results invisible for read_committed, offsets unchanged)
```

- The producer needs a `transactional.id` (unique per running instance).
- Consumers of the output must use `isolation.level=read_committed`, otherwise they also see records of
  aborted transactions.
- Kafka transactions cover **only Kafka**. A change in memory or in a database is not rolled back.

## Small example (Quarkus / SmallRye)

```java
@Inject @Channel("receipts")
KafkaTransactions<String> receipts;               // transactional emitter

@Incoming("payments")                              // batch=true -> one call per poll
public Uni<Void> process(KafkaRecordBatch<String, String> batch) {
    return receipts.withTransaction(batch, emitter -> {      // offsets of the batch are added to the tx
        for (KafkaRecord<String, String> r : batch.getRecords()) {
            emitter.send(KafkaRecord.of(r.getKey(), "receipt for " + r.getPayload()));
        }
        return Uni.createFrom().voidItem();                  // throw / failed Uni -> abort
    });
}
```

```properties
mp.messaging.outgoing.receipts.transactional.id=payment-service-tx
mp.messaging.incoming.payments.batch=true
mp.messaging.incoming.payments.commit-strategy=ignore      # the transaction commits the offsets
mp.messaging.incoming.payments.failure-strategy=ignore     # after abort: re-read from the last committed offset
mp.messaging.incoming.payments.isolation.level=read_committed
```

(Older SmallRye versions call the batch method `withTransactionAndAck(batch, ...)`.)

## Task

1. Change `library-service`:
   - incoming `borrow-requests`: batch mode, `StringDeserializer` (parse the JSON yourself with the
     injected `ObjectMapper`), `commit-strategy=ignore`, `failure-strategy=ignore`, `read_committed`
   - outgoing `borrow-results`: `transactional.id=library-service-tx`, `StringSerializer`
   - `BorrowProcessor`: one `withTransaction(batch, ...)` per batch; keep the duplicate check of ex1.
2. Add a **simulated crash**: config `library.fail-once-isbn` (env `LIBRARY_FAIL_ONCE_ISBN`). The first
   transaction that answers a request for this ISBN throws **after** the results were sent.
3. `borrow-client`: `isolation.level=read_committed` on `borrow-results`.

### Test

```bash
docker compose run --rm build
LIBRARY_FAIL_ONCE_ISBN=978-0201633610 docker compose up -d  library-service     # PowerShell: $env:LIBRARY_FAIL_ONCE_ISBN="978-0201633610"
docker compose run --rm client 978-0201633610                     # BORROWED (after one abort + retry)
docker compose logs library-service | grep -i "transaction\|crash"

docker compose run --rm results read_uncommitted                 # TWO results for the request
docker compose run --rm results read_committed                   # ONE result
docker compose down
```

### Questions

- `read_uncommitted` shows two `BORROWED` results for one request. Where does the first one come from,
  and why can a `read_committed` consumer never see it?
- The aborted transaction had already called `BookStore.borrow`. Why does the retry still answer
  `BORROWED` and not `ALREADY_BORROWED`? What would happen without `ProcessedRequests`?
- Why must `transactional.id` be unique per instance? What is "fencing"?
- "Exactly-once" – exactly once **what**? Which parts of the system does it cover and which not?


