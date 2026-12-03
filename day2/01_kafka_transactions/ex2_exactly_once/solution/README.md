# Solution – 01_kafka_transactions / ex2 (exactly-once with Kafka transactions)



## Run

```bash
LIBRARY_FAIL_ONCE_ISBN=978-0201633610 docker compose up -d
docker compose run --rm client 978-0201633610
docker compose logs library-service
docker compose run --rm results read_uncommitted
docker compose run --rm results read_committed
docker compose down
```

Log of `library-service` (shape):

```
Transaction start: 1 request(s)
Request 7c1e…: BORROWED - Borrowed Design Patterns
Simulated crash BEFORE commit -> transaction aborted, the batch will be read again
Transaction start: 1 request(s)
Request 7c1e…: DUPLICATE, same answer again (BORROWED)
Transaction commit
```

## Answers

- The first result was written by the aborted transaction. The broker keeps the record in the log
  but writes an *abort marker* after it. A `read_committed` consumer skips records of aborted transactions
  (and waits until open transactions are decided).
- `ProcessedRequests` gives the stored answer. Without it the retry would call `BookStore.borrow` again
  and answer `ALREADY_BORROWED` – the book was changed by a transaction that "did not happen".
  Kafka cannot roll back memory or a database: such side effects must be idempotent, or be written to Kafka
  in the same transaction (ex3), or use an outbox (05_Debezium/ex2).
- The broker links open transactions to the `transactional.id`. When a new producer with the same id starts,
  the broker aborts the old open transaction and rejects the old producer ("fencing"). Two **different**
  running instances with the same id would fence each other all the time.
- Exactly once **effect inside Kafka**: each input record leads to its output records and its offset
  commit once, atomically. It does not cover side effects outside Kafka (memory, databases, REST calls,
  e-mails) or consumers that use `read_uncommitted`.


