# Solution – 01_kafka_transactions / ex1 (C#) – idempotent producer and consumer



## Run

See the test in `../README.md`. `borrow-results` shows two identical answers:

```
978-0134685991	{"requestId":"dup-1","isbn":"978-0134685991","status":"BORROWED","message":"Borrowed Effective Java",...}
978-0134685991	{"requestId":"dup-1","isbn":"978-0134685991","status":"BORROWED","message":"Borrowed Effective Java",...}
```

and the log: `Request dup-1: DUPLICATE, sending the same answer again (Borrowed)`.

## Answers

- See `../../ex1_idempotent/solution/README.md`. Here the ids survive a restart (database).
- With two transactions a crash between them leaves "book borrowed" without "request remembered": the repeated
  request then gets `ALREADY_BORROWED`. One transaction makes both happen or none.
- At least as long as a client may retry or Kafka may deliver again (retention of `borrow-requests`, client
  timeouts) – for example 7 days. Clean up with a scheduled `DELETE ... WHERE processed_at < now() - interval '7 days'`
  (a `BackgroundService` with a `PeriodicTimer`).
- `ReturnProcessor` is still not idempotent: a repeated return answers `NOT_BORROWED`. Same fix as borrow
  (exercise for fast students).


