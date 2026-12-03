# 01_kafka_transactions / ex2 (C#) – Exactly-once processing with Kafka transactions

**Goal:** `library-service` reads a request, writes a result and then commits the request offset.
If it crashes **between** "write result" and "commit offset", the request is read again and a second
result is written (ex1 made that harmless, but it is still a duplicate in the topic).
With a **Kafka transaction** the result records and the consumer offsets are committed **together**:
either both happen or none. This is Kafka's *exactly-once* (read → process → write).

## How it works (Confluent.Kafka)

```
producer.InitTransactions(timeout)                          once, at start (fences an old instance with the same id)
loop:
  record = consumer.Consume(ct)
  producer.BeginTransaction()
    await producer.ProduceAsync(result)                     written, but "uncommitted"
    producer.SendOffsetsToTransaction([offset + 1], consumer.ConsumerGroupMetadata, timeout)
  producer.CommitTransaction(timeout)                       result visible + offset moved, atomically
  (or producer.AbortTransaction(timeout); consumer.Seek(record.TopicPartitionOffset)   -> read it again)
```

- Producer: `TransactionalId` (unique per running instance), `EnableIdempotence = true`.
- Consumer: `EnableAutoCommit = false` (the transaction commits), `IsolationLevel = ReadCommitted`.
- Consumers of the output must use `read_committed`, otherwise they also see records of aborted transactions.
- Kafka transactions cover **only Kafka**. The database change is not rolled back.

## Java → C#

Quarkus: `KafkaTransactions.withTransaction(batch, ...)` with `batch=true`, `commit-strategy=ignore`,
`failure-strategy=ignore`. Confluent.Kafka: the calls above, written by you. This solution uses **one transaction
per message** (simpler to read); Quarkus uses one per poll batch (faster).

## Small example

```csharp
var producer = new ProducerBuilder<string, string>(new ProducerConfig
    { BootstrapServers = "kafka:9092", TransactionalId = "payment-service-tx", EnableIdempotence = true }).Build();
producer.InitTransactions(TimeSpan.FromSeconds(30));

var record = consumer.Consume(ct);
producer.BeginTransaction();
try
{
    await producer.ProduceAsync("receipts", new Message<string, string> { Key = record.Message.Key, Value = "receipt" });
    producer.SendOffsetsToTransaction([new TopicPartitionOffset(record.TopicPartition, record.Offset + 1)],
        consumer.ConsumerGroupMetadata, TimeSpan.FromSeconds(30));
    producer.CommitTransaction();
}
catch
{
    producer.AbortTransaction();
    consumer.Seek(record.TopicPartitionOffset);               // process the same message again
}
```

## Task

1. `KafkaProcessor`: transactional loop as above; the DLQ record (poison message) is written in the same transaction.
   `KafkaOptions.TransactionalIdPrefix` (`library-service-tx`); transactional id = prefix + `-` + group id.
2. **Simulated crash:** `Kafka:FailOnceIsbn` (env `LIBRARY_FAIL_ONCE_ISBN`). The first transaction that answers a request
   for this ISBN throws **after** the result was sent → abort + seek back.
3. `Library.BorrowClient`: `IsolationLevel = ReadCommitted` on `borrow-results`.
4. Compose helper `results [read_committed|read_uncommitted] [topic]`.

### Test

```bash
docker compose run build 
LIBRARY_FAIL_ONCE_ISBN=978-0201633610 docker compose up -d library-server --wait   # PowerShell: $env:LIBRARY_FAIL_ONCE_ISBN="978-0201633610"
docker compose run --rm kafka-client 978-0201633610                # BORROWED (after one abort + retry)
docker compose logs library-server | grep -i -E "transaction|crash|duplicate"

docker compose run --rm results read_uncommitted borrow-results    # TWO results for the request
docker compose run --rm results read_committed borrow-results      # ONE result
docker compose down -v
```

### Questions

- Same as `../ex2_exactly_once`: where does the first result come from, why does the retry still answer `BORROWED`,
  why must the transactional id be unique ("fencing"), exactly once **what**?
- In this C# library the borrow is in PostgreSQL. Which order do the DB commit and the Kafka commit have? What happens
  when the service crashes between them – and why is the answer still correct?
- One transaction per message vs. one per batch: what is the cost of each?


