# 03_Sharding / ex1 (C#) – Two partitions, two instances: sharding with Kafka



Start from the day 1 C# Kafka library: `../../../day1/05_Kafka/ex2_cs_dead_letter_queue/solution`.

## C# library and sharding

The C# library keeps its books in PostgreSQL – shared by all instances, so nothing would "move" with a partition.
To show sharding as in the Java exercise, the **Kafka processors** get their own in-memory `ShardBookStore` per
instance. The REST API keeps using PostgreSQL.

## How Kafka shards

```
producer:  partition = toPositive(murmur2(key bytes)) % number of partitions      (Java default partitioner)

borrow-requests  partition 0  ───────►  library-1   (consumer group "library-service-borrows")
                 partition 1  ───────►  library-2
```

**C# pitfall:** `Confluent.Kafka` (librdkafka) does **not** use murmur2 by default but `consistent_random` (CRC32).
A C# producer and a Java producer then put the same ISBN on different partitions. Set
`Partitioner = Partitioner.Murmur2Random` on every C# producer that must agree with Java.

With murmur2 and 2 partitions the 5 books are split like this (same table as in Java):

| Partition | Books |
|-----------|-------|
| 0 | 978-0201633610 Design Patterns, 978-0134685991 Effective Java, 978-1617294945 Spring in Action |
| 1 | 978-0132350884 Clean Code, 978-0596007126 Head First Design Patterns |

## Small example

```csharp
var record = consumer.Consume(ct);                         // ConsumeResult: key, value, partition, offset
log.LogInformation("order {Key} from partition {Partition}", record.Message.Key, record.Partition.Value);

new ProducerConfig { BootstrapServers = "kafka:9092", Partitioner = Partitioner.Murmur2Random };
```

```bash
kafka-topics.sh --create --topic orders --partitions 2 ...
kafka-consumer-groups.sh --describe --group order-service      # who owns which partition
```

## Task

1. `kafka-init`: topics with **2** partitions.
2. `ShardBookStore` (singleton, in memory, the 5 books, `Borrow`, `Return`); the processors use it.
3. Switch off `ReturnProcessor` (only borrow is sharded, as in the Java exercise – see the questions).
   `KafkaProcessor.HandleAsync` gets the `ConsumeResult` (partition) and the scope's services; `Where(record)` →
   `"[library-1, partition 0]"` in the log and in the answer message. `Kafka:Instance` (env `Kafka__Instance`).
4. `Partitioner.Murmur2Random` on the producers (processors and `Library.BorrowClient`).
5. Compose: `library-1` (host port 8081) and `library-2` (8082), same app, `Kafka__Instance`; `library-2` starts after
   `library-1` is healthy. Helpers `borrow-all`, `groups`, `offsets`.

### Test

```bash
docker compose run --rm build
docker compose up -d library-2 --wait
docker compose run --rm groups                  # partition 0 -> one instance, partition 1 -> the other
docker compose run --rm borrow-all              # each answer shows [library-x, partition y]
docker compose run --rm borrow-all              # all ALREADY_BORROWED – from the SAME instance as before
docker compose run --rm offsets                 # records per partition

docker compose stop library-2                   # rebalance: library-1 gets both partitions
docker compose run --rm groups
docker compose run --rm borrow-all              # what happens to the books library-2 had?
docker compose down -v
```

### Questions

- Same as `../ex1_two_partitions`: which instance handled Effective Java and why always the same one, why can
  library-2's books be borrowed again after `stop library-2`, requests without a key, a third instance.
- Remove `Partitioner.Murmur2Random` from `Library.BorrowClient` and run `borrow-all` twice (after `down -v`). Which
  books land on another partition now? What would happen if the Java `borrow-client` and the C# client were used
  at the same time?
- `ReturnProcessor` is switched off in this exercise (see `Program.cs`). Both topics have the same partitions and
  the same key – why is that still not enough when borrow and return have **different consumer groups**?
- The REST API of library-1 says Effective Java is **not** borrowed, the Kafka answer says it is. Why?


