# 03_Sharding / ex1 – Two partitions, two instances: sharding with Kafka

**Goal:** split the library over **two instances**. Each instance owns some of the books (a *shard*).
Kafka does the routing for you: the topic `borrow-requests` gets **2 partitions**, the key is the ISBN,
and both instances are in the same consumer group. Then every request for one book always goes to the
same instance, and its in-memory `BookStore` stays correct – without a shared database.

Start from a copy of `../../kafka`.

## How Kafka shards

```
producer:  partition = toPositive(murmur2(key bytes)) % number of partitions      (default partitioner)

borrow-requests  partition 0  ───────►  library-1   (consumer group "library-service")
                 partition 1  ───────►  library-2
```

- Same key → same partition → same consumer (as long as the group does not change).
- A partition is read by **one** consumer of a group; a consumer can have several partitions.
- More instances than partitions → the extra instances get nothing (partitions = maximum parallelism).

With the default partitioner and 2 partitions the 5 books should be split like this
(murmur2 of the ISBN, computed for this exercise – check it with the test below):

| Partition | Books |
|-----------|-------|
| 0 | 978-0201633610 Design Patterns, 978-0134685991 Effective Java, 978-1617294945 Spring in Action |
| 1 | 978-0132350884 Clean Code, 978-0596007126 Head First Design Patterns |

## Small example

```java
@Incoming("orders")
public void process(ConsumerRecord<String, Order> record) {      // full Kafka record: key, partition, offset
    log.infof("order %s from partition %d", record.key(), record.partition());
}
```

```bash
kafka-topics.sh --create --topic orders --partitions 2 ...
kafka-consumer-groups.sh --describe --group order-service      # who owns which partition
```

## Task

1. Copy `../../kafka`. In `kafka-init` create the topics with **2** partitions.
2. `docker-compose.yml`: replace `library-service` by two services `library-1` and `library-2`
   (same jar, env `LIBRARY_INSTANCE=library-1` / `library-2`).
3. `BorrowProcessor`: take `ConsumerRecord<String, BorrowRequest>` as parameter and add
   "`[library-1, partition 0]`" to the log and to the answer message.
4. Helper services (optional): `borrow-all` (client for all 5 books), `groups` (consumer group),
   `offsets` (records per partition).

### Test

```bash
docker compose run --rm build
docker compose up -d library-1 library-2
docker compose run --rm groups                  # partition 0 -> one instance, partition 1 -> the other
docker compose run --rm borrow-all              # each answer shows [library-x, partition y]
docker compose run --rm borrow-all              # all ALREADY_BORROWED – from the SAME instance as before
docker compose run --rm offsets                 # records per partition

docker compose stop library-2                   # rebalance: library-1 gets both partitions
docker compose run --rm groups
docker compose run --rm borrow-all              # what happens to the books library-2 had?
docker compose down
```

### Questions

- Which instance handled Effective Java, and why always the same one?
- After `stop library-2`, the books of library-2 can be borrowed **again**. Why? (Fix: ex3.)
- What happens if the client sends requests **without a key**? Try it with the console producer.
- You start a third instance `library-3`. What does it do? What if you then increase the partitions to 3 –
  do the books stay on the same instance?


