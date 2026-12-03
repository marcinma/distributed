# 01_kafka_transactions / ex1 – Idempotent producer and idempotent consumer

**Goal:** Kafka delivers messages **at least once**. A request can arrive twice: the client sends it
again after a timeout, or the service reads it again after a crash or a rebalance. Make the library
safe for that: the same request must give the **same answer**, and the book is borrowed only once.

Time: about 30 minutes. Start from a copy of `../../kafka`.

## Two kinds of "idempotent"

| Where | Problem | Fix |
|-------|---------|-----|
| **Producer** → broker | the producer sends again after a timeout, the first write had worked → record twice in the topic | `enable.idempotence=true` + `acks=all`: the broker drops the copy (producer id + sequence number). Default since Kafka clients 3.0. |
| **Consumer** (your code) | the same request is **processed** twice | remember what you already did, keyed by a unique id (here `requestId`) |

The producer setting does **not** help for the consumer case: the client really sent two records.

## Small example

```java
@ApplicationScoped
public class ProcessedPayments {
    private final Map<String, Receipt> done = new ConcurrentHashMap<>();

    public Receipt pay(String paymentId, Money amount) {
        // computeIfAbsent: the second call with the same id returns the first receipt
        return done.computeIfAbsent(paymentId, id -> bank.charge(amount));
    }
}
```

```properties
mp.messaging.outgoing.receipts.acks=all
mp.messaging.outgoing.receipts.enable.idempotence=true
```

## Task

1. Copy `../../kafka` (without `target/`).
2. See the problem first: start everything and send **one request twice** with the same `requestId`
   (use the console producer, see "Test"). Look at `borrow-results`: the first answer is `BORROWED`,
   the second `ALREADY_BORROWED` – for the same request.
3. In `library-service` write `ProcessedRequests`: `requestId` → `BorrowResult`, limited to the last
   1000 ids (an LRU map: `LinkedHashMap` with `removeEldestEntry`).
4. In `BorrowProcessor`: if the request id is known, send the stored answer again and do **not** call
   `BookStore`. Otherwise process it and remember the answer.
5. Set `acks=all` and `enable.idempotence=true` on the outgoing channel `borrow-results`.
6. Optional: add two helper services to `docker-compose.yml` – `send-twice` (console producer) and
   `results` (console consumer).

### Test

```bash
docker compose up -d

# Same request twice (requestId dup-1). With the solution's helper service:
docker compose run --rm send-twice
# ... or by hand:
printf '%s\n%s\n' '978-0134685991|{"requestId":"dup-1","isbn":"978-0134685991"}' \
                  '978-0134685991|{"requestId":"dup-1","isbn":"978-0134685991"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 \
  --topic borrow-requests --property parse.key=true --property key.separator='|'

docker compose run --rm results                  # 2 x BORROWED for dup-1
docker compose logs library-service | grep DUPLICATE
docker compose run --rm client                   # a NEW request id -> ALREADY_BORROWED (correct)
docker compose down
```

### Questions

- Restart `library-service` and send `dup-1` again. What happens, and why?
  Where should `ProcessedRequests` live in a real service?
- Why is it better to send the **same answer again** than to ignore the duplicate?
- The key of the map is the `requestId` chosen by the client. What if a client reuses ids by mistake?
- With `enable.idempotence=true`, can a record still be written twice if the **service** crashes after
  the write but before the offset commit? Which mechanism solves that? (Exercise ex2.)


