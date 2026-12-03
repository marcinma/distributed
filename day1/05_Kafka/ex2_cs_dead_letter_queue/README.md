# 05_Kafka / ex2 (C#) – Poison messages and a dead letter queue

**Goal:** One broken message must not stop the library. In ex1 an
exception stops the processor, and after a restart it reads the **same** broken message again. You add input
validation and a *dead letter queue* (DLQ): broken messages go to an extra topic with the reason in the headers,
and the processor goes on.

Start from your ex1 (C#) result or `../ex1_cs_return_over_kafka/solution`.



## Small example

```csharp
try
{
    await ProcessAsync(record, producer, ct);
}
catch (Exception e) when (e is JsonException or InvalidRequestException)      // poison: fails on every try
{
    await producer.ProduceAsync("renew-requests-dlq", new Message<string, string>
    {
        Key = record.Message.Key,
        Value = record.Message.Value,                                           // unchanged, can be replayed
        Headers = new Headers
        {
            { "dead-letter-reason", Encoding.UTF8.GetBytes(e.Message) },
            { "dead-letter-offset", Encoding.UTF8.GetBytes(record.Offset.Value.ToString()) }
        }
    }, ct);
}
consumer.StoreOffset(record);                                                   // go on with the next message
```

## Task

1. `RequestValidator.Check(requestId, isbn)`: a missing or blank `requestId` or `isbn` throws an
   `InvalidRequestException`. (An unknown ISBN like `123` is **not** broken – it still gets `NOT_FOUND`.)
   Call it at the start of `BorrowProcessor` and `ReturnProcessor`.
2. **Try it without DLQ first:** send a broken request (see below), then a normal `kafka-client`. What happens?
   Look at `docker compose logs library-server`.
3. `Kafka:FailureStrategy` = `fail` | `ignore` | `dead-letter-queue`. In `KafkaProcessor`: for **poison** messages
   (`JsonException`, `InvalidRequestException`) write the message to `<topic>-dlq` with the headers
   `dead-letter-reason`, `dead-letter-cause`, `dead-letter-topic`, `dead-letter-partition`, `dead-letter-offset`,
   then store the offset. Other exceptions still stop the processor.
4. `kafka-init` creates `borrow-requests-dlq` and `return-requests-dlq`.

### Test

```bash
docker compose run --rm build

KAFKA_FAILURE_STRATEGY=fail docker compose up -d library-server --wait      # step 2: without DLQ

# Broken borrow request: no requestId
docker compose run --rm kafka-send borrow-requests '978-0134685991|{"isbn":"978-0134685991"}'
docker compose run --rm kafka-client 978-0134685991            # TIMEOUT, exit code 2
docker compose logs library-server | grep -i stopped

docker compose up -d library-server --wait                     # default: dead-letter-queue
docker compose run --rm kafka-client 978-0134685991            # BORROWED - the old broken message went to the DLQ
docker compose run --rm kafka-send borrow-requests '978-0132350884|not json at all'
docker compose run --rm kafka-client 978-0132350884            # BORROWED
docker compose run --rm kafka-read borrow-requests-dlq         # both broken messages, reason in the headers
docker compose down -v
```

### Questions

- Same as `../ex2_dead_letter_queue`: why does a restart not help with `fail`, who reads the DLQ, should an unknown
  ISBN go to the DLQ, `ignore` vs. `dead-letter-queue`?
- This solution sends only *poison* messages to the DLQ. Why should "database down" **not** send the request to
  the DLQ? (The Quarkus DLQ catches every exception – what happens there when PostgreSQL is down for a minute?)
- The DLQ message is written, then the offset is stored. What happens if the service crashes in between?

## Solution

`solution/` – complete projects (copy of `../ex1_cs_return_over_kafka/solution` plus the changes in `solution/README.md`).
