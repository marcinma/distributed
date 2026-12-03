# Solution – 01_kafka_transactions / ex2 (C#) – exactly-once with Kafka transactions



## Run

See the test in `../README.md`. Log of `library-server` (shape):

```
Transaction start: borrow-requests offset 0
Request 7c1e…: borrow 978-0201633610
Result  7c1e…: Borrowed - Borrowed Design Patterns
Simulated crash BEFORE commit (isbn 978-0201633610) -> transaction aborted, the message will be read again
Transaction start: borrow-requests offset 0
Request 7c1e…: DUPLICATE, sending the same answer again (Borrowed)
Transaction commit
```

## Answers

- See `../../ex2_exactly_once/solution/README.md`.
- First the DB transaction (book + `processed_requests`) commits inside `HandleAsync`, then the Kafka transaction
  (result + offset). A crash between them: the database says "done", Kafka says "not done" → the message is read
  again → `ProcessedRequests` returns the stored answer → the Kafka transaction now commits. The DB part is
  idempotent, the Kafka part is transactional: together the effect happens once ("effectively once").
- Per message: a commit (a round trip to the transaction coordinator, transaction markers in every partition) for
  every request – slow. Per batch: much less overhead, but an abort repeats the whole batch and the answers come
  later (latency).

