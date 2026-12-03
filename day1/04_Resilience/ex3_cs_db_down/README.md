# 04_Resilience / ex3 (C#) – The database is down

**Goal:** the C# version of `../ex3_db_down`. Since ex1 the library depends on PostgreSQL. When the database is
slow or down, every request hangs or ends with `500`. Make the service degrade in a controlled way:

- reads (`GET /books`) answer from the last good copy,
- writes (`POST`, `borrow`, `return`) answer quickly with `503 Service Unavailable` + `Retry-After`,
- short glitches are hidden by a retry, long outages open a circuit breaker,
- `/health/ready` shows that the database is down.

Start from your ex2 (C#) result or `../ex2_cs_concurrent_borrow/solution`.



```
Retry( CircuitBreaker( Timeout( database call ) ) )   + catch = fallback
```

## Small example

```csharp
builder.Services.AddResiliencePipeline("members-db", pipeline => pipeline
    .AddRetry(new RetryStrategyOptions
    {
        MaxRetryAttempts = 2, Delay = TimeSpan.FromMilliseconds(300), BackoffType = DelayBackoffType.Constant,
        ShouldHandle = new PredicateBuilder().Handle<NpgsqlException>().Handle<TimeoutRejectedException>()
    })
    .AddCircuitBreaker(new CircuitBreakerStrategyOptions
    {
        FailureRatio = 0.5, MinimumThroughput = 4, SamplingDuration = TimeSpan.FromSeconds(30),
        BreakDuration = TimeSpan.FromSeconds(10),
        ShouldHandle = new PredicateBuilder().Handle<NpgsqlException>().Handle<TimeoutRejectedException>()
    })
    .AddTimeout(TimeSpan.FromSeconds(2)));

app.MapGet("/members", async (ResiliencePipelineProvider<string> pipelines, MemberStore store, HttpResponse response) =>
{
    try
    {
        return Results.Ok(await pipelines.GetPipeline("members-db").ExecuteAsync(async ct => await store.ListAsync(ct)));
    }
    catch (Exception e) when (e is BrokenCircuitException or NpgsqlException or TimeoutRejectedException)
    {
        response.Headers.RetryAfter = "10";
        return Results.Json(new ErrorMessage("Database not reachable"), statusCode: 503);    // fallback
    }
});
```

**Pitfall:** if `ShouldHandle` handles every exception, also *business* results (`BookNotFoundException` → 404,
`BookAlreadyBorrowedException` → 409) are retried and open the circuit. Count only database problems.

## Task

1. Package `Microsoft.Extensions.Diagnostics.HealthChecks.EntityFrameworkCore`; health checks
   `/health/ready` (database check) and `/health/live` (no checks); JSON body like Quarkus (`status`, `checks`).
2. Connection string: `Timeout=2;Command Timeout=5` – fail fast (otherwise the timeout waits for a hanging driver).
3. `DbResilience`: pipelines `db-read` (timeout 2 s) and `db-write` (timeout 3 s), each with retry and its own
   circuit breaker; a predicate `IsDatabaseProblem`; the circuit state as text (CLOSED / OPEN / HALF_OPEN).
4. `GET /books`: run in `db-read`, keep the last list; fallback = this copy with `X-Fallback: true` and
   `X-Circuit-State`; no copy yet → `503`.
5. `POST /books`, `PUT .../borrow`, `PUT .../return`: run in `db-write`; fallback → `503` + `Retry-After: 10` +
   `{"error":"Database not reachable, try again later"}`. `404`, `409` and `400` stay as they are.

### Test

```bash
docker compose run --rm build
docker compose up -d library-server --wait
curl -s -i http://localhost:8080/books                     # 200, X-Fallback: false (fills the copy)

docker compose stop postgres                               # database down
curl -s -i http://localhost:8080/books                     # 200, X-Fallback: true, old copy
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/borrow   # 503 + Retry-After: 10
curl -s -i -X POST http://localhost:8080/books -H 'Content-Type: application/json' -d '{"isbn":"1"}'   # still 400
curl -s http://localhost:8080/health/ready                 # status DOWN, database check DOWN
# call /books a few times: X-Circuit-State becomes OPEN, answers come immediately

docker compose start postgres                              # database back
sleep 10
curl -s -i http://localhost:8080/books                     # X-Fallback: false (circuit HALF_OPEN -> CLOSED)
docker compose down -v
```

Also try `docker compose pause postgres` (the database hangs instead of being gone) and compare the response
times. `docker compose unpause postgres` ends it.

### Questions

- Same as `../ex3_db_down`: was the book borrowed after a timeout? Why is the retry outside the circuit breaker?
  What does `GET /books/{isbn}` answer while the database is down? What about three instances?
- In Java an invalid body needed `skipOn = ConstraintViolationException.class`. Why is it not needed here?
  (Hint: when does `AddValidation()` run?)
- Polly cancels the `CancellationToken` on timeout. What happens if a method ignores the token?


