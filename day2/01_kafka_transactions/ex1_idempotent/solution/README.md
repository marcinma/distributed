# Solution – 01_kafka_transactions / ex1 (idempotent producer and consumer)



## Run

```bash
docker compose up -d
docker compose run --rm send-twice      # requestId dup-1, twice
docker compose run --rm results
docker compose down
```

`results` shows two identical answers:

```
978-0134685991	{"requestId":"dup-1","isbn":"978-0134685991","status":"BORROWED","message":"Borrowed Effective Java",...}
978-0134685991	{"requestId":"dup-1","isbn":"978-0134685991","status":"BORROWED","message":"Borrowed Effective Java",...}
```

and the log of `library-service`: `Request dup-1: DUPLICATE, sending the same answer again (BORROWED)`.

## Answers

- After a restart the map is empty, and `dup-1` gets `ALREADY_BORROWED`. The processed ids must be stored
  durably, **in the same transaction** as the change of the book (for example a table `processed_requests`
  next to the `books` table – see day 1, 04_Resilience).
- The first answer may have been lost (that is often why the client sent again). The same answer lets the
  client finish; ignoring it would leave the client waiting until its timeout.
- Then a new request is treated as an old one. Ids must be unique (UUID) – the server cannot check that.
- Yes. Idempotence works per producer session and per partition: it removes retries of one `send`, not a
  second processing of the same input. Kafka **transactions** (ex2) commit the output and the consumer
  offset together.


