# Solution – 01_kafka_transactions / ex3 (one transaction, two topics)



## Run

```bash
LIBRARY_FAIL_ONCE_ISBN=978-0201633610 docker compose up -d
docker compose run --rm client 978-0201633610
docker compose run --rm results read_committed book-events
docker compose run --rm results read_uncommitted book-events
docker compose down
```

`book-events` (committed):

```
978-0201633610	{"eventId":"borrowed-7c1e…","requestId":"7c1e…","isbn":"978-0201633610","type":"BOOK_BORROWED","title":"Design Patterns","at":1796…}
```

## Answers

- Yes, with `read_committed`: answer and event are in the same transaction, so both are visible or none.
- The aborted transaction is invisible, so the committed log would have the answer but **no** event –
  exactly the inconsistency the transaction should prevent. Re-sending the stored outcome fixes it.
- Two – the first transaction was committed, and the duplicate request produced the same records again in a
  second, also committed transaction. Both have the same `eventId`, so a consumer must be idempotent:
  drop an event whose `eventId` it has already handled.
- No. Kafka transactions and database transactions are separate; there is no shared commit (Kafka does not
  support XA). Options: write to the database first and publish from it with an **outbox** table + CDC
  (05_Debezium/ex2); or make the database write idempotent and accept at-least-once; or a saga
  (04_DistributedTransactions).


