# 04_Resilience / ex3 – The database is down

**Goal:** since ex1 the library depends on PostgreSQL. When the database is slow or down, every request
hangs or ends with `500`. Make the service degrade in a controlled way:

- reads (`GET /books`) answer from the last good copy,
- writes (`POST`, `borrow`, `return`) answer quickly with `503 Service Unavailable` + `Retry-After`,
- short glitches are hidden by a retry, long outages open a circuit breaker,
- `/q/health/ready` shows that the database is down. (default in qarkus)

Start from your ex2 result or `../ex2_concurrent_borrow/solution`.


## Small example

MicroProfile Fault Tolerance annotations work together like layers:

```
Fallback( Retry( CircuitBreaker( Timeout( your method ) ) ) )
```

```java
@GET
@Path("members")
@Timeout(value = 2, unit = ChronoUnit.SECONDS)                       // stop waiting after 2 s
@Retry(maxRetries = 2, delay = 300, delayUnit = ChronoUnit.MILLIS,    // 3 attempts in total
       abortOn = CircuitBreakerOpenException.class)                   // no retry while the circuit is OPEN
@CircuitBreaker(requestVolumeThreshold = 4, failureRatio = 0.5,
                delay = 10, delayUnit = ChronoUnit.SECONDS)           // 2 of 4 failed -> OPEN for 10 s
@Fallback(fallbackMethod = "membersFallback")                         // same parameters + return type
public Response members() { ... }

public Response membersFallback() {
    return Response.status(503).header("Retry-After", "10").build();
}

    @Retry(maxRetries = 2, delay = 300, delayUnit = ChronoUnit.MILLIS,
            abortOn = {CircuitBreakerOpenException.class, ConstraintViolationException.class})

    // circuitBreakers.currentState(name_of_breaker)
```

**Pitfall:** every exception counts as a failure – also a *client* error. Use `abortOn` / `skipOn` for
exceptions that must not be retried or turned into a fallback (for example
`ConstraintViolationException` → must stay `400`).

## Task

1. `quarkus-smallrye-health` to `pom.xml`.
2. In `application.properties` make the database calls fail fast (otherwise `@Timeout` waits for a
   hanging driver):
   - `quarkus.datasource.jdbc.acquisition-timeout=2S`
   - JDBC driver properties `connectTimeout=2`, `loginTimeout=2`, `socketTimeout=5`
     (`quarkus.datasource.jdbc.additional-jdbc-properties.<name>`)
3. `GET /books`: `@Timeout`, `@Retry`, `@CircuitBreaker` (name it with `@CircuitBreakerName("db-read")`),
   `@Fallback`. Keep the last list read from the database; the fallback returns it with header
   `X-Fallback: true` and `X-Circuit-State`. No copy yet → `503`.
4. `POST /books`, `PUT /books/{isbn}/borrow`, `PUT /books/{isbn}/return`: the same annotations, fallback
   → `503` + `Retry-After: 10` + `{"error":"Database not reachable, try again later"}`.
   Make sure an invalid body still gives `400`.
5. `404` and `409` must **not** count as failures. (They are returned as `Response`, not thrown – check it.)

### Test

```bash
docker compose run build
docker compose up -d library-server
curl -s -i http://localhost:8080/books                     # 200, X-Fallback: false (fills the copy)

docker compose stop postgres                               # database down
curl -s -i http://localhost:8080/books                     # 200, X-Fallback: true, old copy
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/borrow   # 503 + Retry-After: 10
curl -s -i -X POST http://localhost:8080/books -H 'Content-Type: application/json' -d '{"isbn":"1"}'   # still 400
curl -s http://localhost:8080/q/health/ready               # status DOWN, database check DOWN
# call /books a few times: X-Circuit-State becomes OPEN, answers come immediately

docker compose start postgres                              # database back
sleep 10
curl -s -i http://localhost:8080/books                     # after 2 good calls: X-Fallback: false, CLOSED
docker compose down -v
```

Also try `docker compose pause postgres` (the database hangs instead of being gone) and compare the
response times. `docker compose unpause postgres` ends it.

### Questions

- `borrow` got a timeout after 3 s. Was the book borrowed or not? What should the client do?
  (Hint: what does a second borrow answer?)
- Why is `Retry` outside the circuit breaker, and why `abortOn = CircuitBreakerOpenException.class`?
- `GET /books/{isbn}` has no fault tolerance. What does it answer while the database is down?
  Would a cached answer be correct for a single book?
- The cached list is in memory of one server instance. What happens with three instances behind a load balancer?

## Solution

`solution/` – complete project (copy of `../ex2_concurrent_borrow/solution` plus the changes in `solution/README.md`).
