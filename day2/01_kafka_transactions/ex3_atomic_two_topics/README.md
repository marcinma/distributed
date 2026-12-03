# 01_kafka_transactions / ex3 – One transaction, two topics

**Goal:** besides the answer for the client, the library now publishes a **fact** for other services:
`BOOK_BORROWED` on topic `book-events` (for statistics, notifications, a search index …).
Answer and event must be consistent: no answer "BORROWED" without an event, and no event for a borrow
that did not happen. Write both – and the consumer offsets – in **one** Kafka transaction.

 Start from your ex2 result or `../ex2_exactly_once/solution`.

## Small example

A transactional producer can write to any topic. Choose the topic per record with metadata:

```java
OutgoingKafkaRecordMetadata<String> toAudit = OutgoingKafkaRecordMetadata.<String>builder()
        .withTopic("audit-events")
        .withKey(orderId)
        .build();

return producer.withTransaction(batch, emitter -> {
    emitter.send(KafkaRecord.of(orderId, receiptJson));                 // default topic of the channel
    emitter.send(Message.of(auditJson, Metadata.of(toAudit)));           // other topic, same transaction
    return Uni.createFrom().voidItem();
});
```

## Task

1. Add topic `book-events` to `kafka-init`.
2. New record `BookEvent(eventId, requestId, isbn, type, title, at)`. `eventId` must be the same when the
   same request is processed again (derive it from `requestId`).
3. In `BorrowProcessor`, for every **new** `BORROWED` answer also send a `BookEvent` to `book-events`,
   in the same `withTransaction(...)`.
4. `ProcessedRequests` must now remember the whole outcome (answer **and** event), so a repeated batch
   produces exactly the same records.
5. Keep the simulated crash of ex2.

### Test

```bash
docker compose run --rm build
LIBRARY_FAIL_ONCE_ISBN=978-0201633610 docker compose up -d library-service 
docker compose run --rm client 978-0201633610
docker compose run --rm client 978-0134685991

docker compose run --rm results read_committed borrow-results     # 2 answers
docker compose run --rm results read_committed book-events        # 2 events
docker compose run --rm results read_uncommitted book-events      # 3 events: one from the aborted transaction
docker compose down
```

### Questions

- Count `BORROWED` answers and `BOOK_BORROWED` events with `read_committed`. Are they always equal? Why?
- Why must `ProcessedRequests` store the event too? What would the committed topics contain after the
  abort + retry if the retry sent the answer but no event?
- A client sends the same request again **after** the first transaction was committed. How many events with
  that `eventId` are now in `book-events`? How should a consumer of `book-events` handle that?
- The library also wants to write the borrow to PostgreSQL. Can the database write be part of the Kafka
  transaction? What are the options? (Preview: 04_DistributedTransactions, 05_Debezium/ex2 outbox.)


