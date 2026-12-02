# Solution – 04_Resilience / ex3 (the database is down)


## Run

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

## Answers

- Unknown – the `UPDATE` may have committed before the timeout. The client should try again after
  `Retry-After`. A second borrow answers `200` (it was not borrowed) or `409` (it was) – both are safe,
  because the operation changes the state only once (ex2). This is why idempotent write operations
  matter for retries.
- Retry is the outer layer, so every attempt passes through the breaker and is counted. While the
  circuit is OPEN, each attempt fails at once with `CircuitBreakerOpenException`; retrying it only wastes
  time, so `abortOn` stops the retry and the fallback answers immediately.
- It answers `500` (the exception is not handled). For a single book a cached answer can be wrong in an
  important way (e.g. "available" when it is borrowed), so `503` would be the honest answer.
- Each instance has its own copy, so users can see different lists for a while. A shared cache (e.g.
  Redis) or a read replica of the database are the usual next steps.


