# Solution – 05_Kafka / ex1 (C#) – borrow and return over Kafka

## Run

See the test in `../README.md`. Example answer on `return-results`:

```
978-0134685991	{"requestId":"r-1234","isbn":"978-0134685991","status":"RETURNED","message":"Returned Effective Java","book":{"isbn":"978-0134685991","title":"Effective Java","borrowed":false}}
```

The Java `borrow-client` of `../../ex1_return_over_kafka/solution` works with this C# service, too (same topics,
same JSON) – start it with `KAFKA_BOOTSTRAP_SERVERS=localhost:9094` from the host.

## Answers

- See `../../ex1_return_over_kafka/solution/README.md`.
- The request is read again after the restart and handled a second time. Borrow: the second time the book is
  already borrowed → a second result `ALREADY_BORROWED` with the same `requestId`; the client took the first
  answer and ignores the second. Return: the same with `NOT_BORROWED`. The state is correct (the conditional
  `UPDATE` of 04/ex2 changes it once), but the result topic contains two answers – day 2
  (01_kafka_transactions) makes this exactly-once.
- With a consumer group, the partitions are assigned some time after `Subscribe`, and `Latest` is resolved at the
  first fetch. A fast library service could write the answer before that – the client starts after it and
  waits until the timeout.

