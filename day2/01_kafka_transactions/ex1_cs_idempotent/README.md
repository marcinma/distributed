# 01_kafka_transactions / ex1 (C#) – Idempotent producer and idempotent consumer

**Goal:** the C# version of `../ex1_idempotent`. Kafka delivers messages **at least once**. A request can arrive
twice: the client sends it again after a timeout, or the service reads it again after a crash or a rebalance.
Make the C# library safe for that: the same request must give the **same answer**, and the book is borrowed only once.

Time: about 30 minutes. Start from the day 1 C# Kafka library: `../../../day1/05_Kafka/ex2_cs_dead_letter_queue/solution`.

## Two kinds of "idempotent"

| Where | Problem | Fix |
|-------|---------|-----|
| **Producer** → broker | the producer sends again after a timeout, the first write had worked → record twice in the topic | `EnableIdempotence = true` + `Acks.All` (producer id + sequence number). **librdkafka's default is `false`** – set it. |
| **Consumer** (your code) | the same request is **processed** twice | remember what you already did, keyed by a unique id (here `requestId`) |

The producer setting does **not** help for the consumer case: the client really sent two records.

## Java → C#

The Java version remembers the last 1000 ids in an in-memory LRU map (lost on restart). The C# library already has
PostgreSQL, so it stores the answers in a table `processed_requests` – **in the same database transaction** as the
borrow. That is the durable solution the Java answers recommend.

## Small example

```csharp
await using var tx = await db.Database.BeginTransactionAsync(ct);

var known = await db.ProcessedPayments.AsNoTracking().FirstOrDefaultAsync(p => p.PaymentId == paymentId, ct);
if (known is not null) return known.Receipt;                         // second call: the first receipt

var receipt = await bank.ChargeAsync(amount, ct);                     // the real work (once)
db.ProcessedPayments.Add(new ProcessedPayment { PaymentId = paymentId, Receipt = receipt });
await db.SaveChangesAsync(ct);
await tx.CommitAsync(ct);                                             // work + "remembered" together
```

```csharp
new ProducerConfig { BootstrapServers = "kafka:9092", Acks = Acks.All, EnableIdempotence = true };
```

## Task

1. See the problem first: start everything and send **one request twice** with the same `requestId`
   (`docker compose run --rm send-twice`). Look at `borrow-results`: `BORROWED`, then `ALREADY_BORROWED` – for the
   same request.
2. `ProcessedRequestEntity` (table `processed_requests`: `request_id` key, `operation`, `result_json`,
   `processed_at`) and `DbSet` in `LibraryDbContext`.
3. `ProcessedRequests` (scoped): `FindAsync<T>(requestId)`, `AddAsync(requestId, operation, result)`.
4. `KafkaProcessor.HandleAsync` gets the scope's `IServiceProvider` (instead of only the `BookStore`).
5. `BorrowProcessor`: in **one** DB transaction – known id → return the stored answer (log `DUPLICATE`), otherwise
   borrow and store the answer.
6. Producer: `EnableIdempotence = true`.
7. Compose helper `send-twice`.

### Test

```bash
docker compose run  build 
docker compose up -d library-server --wait
docker compose run --rm send-twice                       # requestId dup-1, twice
docker compose run --rm kafka-read borrow-results         # 2 x BORROWED for dup-1
docker compose logs library-server | grep DUPLICATE
docker compose restart library-server
docker compose run --rm send-twice                       # dup-1 again: still BORROWED (stored in the DB)
docker compose run --rm kafka-client                     # a NEW request id -> ALREADY_BORROWED (correct)
docker compose exec postgres psql -U library -c "select request_id, operation, processed_at from processed_requests"
docker compose down -v
```

### Questions

- Same as `../ex1_idempotent`: same answer vs. ignoring, reused ids, producer idempotence vs. a crash before the
  offset commit.
- Why must "book changed" and "request remembered" be in **one** DB transaction? What can happen with two?
- `processed_requests` grows forever. How long must an id be kept? How would you clean up?


