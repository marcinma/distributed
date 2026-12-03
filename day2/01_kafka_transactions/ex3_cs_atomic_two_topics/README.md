# 01_kafka_transactions / ex3 (C#) – One transaction, two topics

**Goal:** the C# version of `../ex3_atomic_two_topics`. Besides the answer for the client, the library now publishes a
**fact** for other services: `BOOK_BORROWED` on topic `book-events`. Answer and event must be consistent: no answer
"BORROWED" without an event, and no event for a borrow that did not happen. Write both – and the consumer offset –
in **one** Kafka transaction.

 Start from your ex2 (C#) result or `../ex2_cs_exactly_once/solution`.

## Small example

A transactional producer can write to any topic inside one transaction:

```csharp
producer.BeginTransaction();
await producer.ProduceAsync("receipts",     new Message<string, string> { Key = orderId, Value = receiptJson });
await producer.ProduceAsync("audit-events", new Message<string, string> { Key = orderId, Value = auditJson });
producer.SendOffsetsToTransaction(offsets, consumer.ConsumerGroupMetadata, timeout);
producer.CommitTransaction();                 // both records visible together - or none
```

## Task

1. Add topic `book-events` to `kafka-init`.
2. New record `BookEvent(EventId, RequestId, Isbn, Type, Title, At)`. `EventId` must be the same when the same
   request is processed again (derive it from `RequestId`). `BorrowOutcome(Result, Event)`.
3. `KafkaProcessor`: a virtual `OutputRecords(result)` – the `(topic, value)` pairs of one result, all produced in
   the transaction. Default: the result to `OutputTopic`.
4. `BorrowProcessor`: result type `BorrowOutcome`; for every **new** `BORROWED` answer also an event to `book-events`.
5. `ProcessedRequests` must now store the whole outcome (answer **and** event), so a repeated message produces
   exactly the same records.
6. Keep the simulated crash of ex2.

### Test

```bash
docker compose run --rm build 
LIBRARY_FAIL_ONCE_ISBN=978-0201633610 docker compose up -d library-server --wait
docker compose run --rm kafka-client 978-0201633610
docker compose run --rm kafka-client 978-0134685991

docker compose run --rm results read_committed borrow-results     # 2 answers
docker compose run --rm results read_committed book-events        # 2 events
docker compose run --rm results read_uncommitted book-events      # 3 events: one from the aborted transaction
docker compose down -v
```

### Questions

- Same as `../ex3_atomic_two_topics`: are answers and events always equal with `read_committed`? Why store the event
  too? A repeated request **after** the commit – how many events with that `eventId`? Can the database write be part
  of the Kafka transaction?
- `At` is stored in `processed_requests`. Why must the repeated processing **not** take a new timestamp?

## Solution

