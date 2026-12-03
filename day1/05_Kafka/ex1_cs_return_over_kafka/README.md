# 05_Kafka / ex1 (C#) – Borrow and return a book over Kafka

**Goal:** the C# version of `../ex1_return_over_kafka`. The C# library from 04 (REST + PostgreSQL) also offers its
operations over **Kafka**: `borrow-requests` → `borrow-results` and `return-requests` → `return-results`.
Both run as background processors in the **same** service and use the **same** `BookStore` as REST – a book
borrowed over Kafka is borrowed for REST, too.

Start from your 04/ex3 (C#) result or `../../04_Resilience/ex3_cs_db_down/solution`.


## Kafka in Docker Compose

Copy `kafka` and `kafka-init` from `../ex1_return_over_kafka/solution/docker-compose.yml` (Kafka 4.1.1, KRaft,
listeners `kafka:9092` for containers and `localhost:9094` for the host). `kafka-init` creates the 4 topics.

## Small example

```csharp
public sealed record RenewRequest(string? RequestId, string? Isbn);
public sealed record RenewResult(string? RequestId, string? Isbn, string Status);

public sealed class RenewProcessor(IServiceScopeFactory scopes) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken ct) => Task.Run(async () =>
    {
        var config = new ConsumerConfig { BootstrapServers = "kafka:9092", GroupId = "library-service-renewals",
                                          AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoOffsetStore = false };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = "kafka:9092" }).Build();
        consumer.Subscribe("renew-requests");
        while (!ct.IsCancellationRequested)
        {
            var record = consumer.Consume(ct);                                   // blocks until a message arrives
            var request = JsonSerializer.Deserialize<RenewRequest>(record.Message.Value, KafkaJson.Options)!;
            var result = new RenewResult(request.RequestId, request.Isbn, "RENEWED");
            await producer.ProduceAsync("renew-results", new Message<string, string>
                { Key = record.Message.Key, Value = JsonSerializer.Serialize(result, KafkaJson.Options) }, ct);
            consumer.StoreOffset(record);                                        // only now: "done"
        }
    }, ct);
}

builder.Services.AddHostedService<RenewProcessor>();
```

## Task

1. Package `Confluent.Kafka`; `KafkaOptions` (`Kafka:BootstrapServers`).
2. `Messages.cs`: `BorrowRequest/BorrowResult`, `ReturnRequest/ReturnResult` with the same JSON as the Java
   service (status as text: `BORROWED`, `NOT_FOUND`, `ALREADY_BORROWED`, `RETURNED`, `NOT_BORROWED`).
3. `KafkaProcessor<TRequest, TResult>` (base class: consume loop, scope per message, JSON, produce, store offset)
   and the two processors `BorrowProcessor` / `ReturnProcessor`, each with its **own** consumer group.
4. An exception must stop only the processor, not the REST API:
   `HostOptions.BackgroundServiceExceptionBehavior = Ignore`.
5. Console app `Library.BorrowClient` (the C# version of the Java `borrow-client`): send a `BorrowRequest`, wait
   for the `BorrowResult` with the same `requestId`, exit code 0 / 1 / 2.
6. Compose: `kafka`, `kafka-init`, `Kafka__BootstrapServers=kafka:9092` for the server, client services.

### Test

```bash
docker compose run --rm build
docker compose up -d library-server --wait
docker compose run --rm kafka-client 978-0134685991     # BORROWED (over Kafka)
curl -s http://localhost:8080/books/978-0134685991      # "borrowed":true (the same database)
docker compose run --rm kafka-return 978-0134685991     # return request (console producer)
docker compose run --rm kafka-read return-results       # ... "status":"RETURNED" ...
docker compose run --rm kafka-client 978-0134685991     # BORROWED again
docker compose logs library-server | grep -i -E "borrow|return"
docker compose down -v
```

### Questions

- Same as `../ex1_return_over_kafka`: order of "borrow" then "return" on two topics, own consumer group per
  topic, a request sent while the service is stopped.
- The offset is stored after `ProduceAsync`, but committed by auto-commit up to 5 s later. What happens when the
  service crashes in between? Is that a problem for borrow? For return?
- The client assigns the partitions of `borrow-results` at their end **before** it sends. What could go wrong if
  it subscribed with a consumer group and `AutoOffsetReset = Latest` instead?

## Solution

`solution/` – complete projects (copy of `../../04_Resilience/ex3_cs_db_down/solution` plus the changes in
`solution/README.md`).
