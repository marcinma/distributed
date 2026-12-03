# Solution – 05_Kafka / ex2 (C#) – poison messages and a dead letter queue



## Run

See the test in `../README.md`. The DLQ consumer shows something like:

```
dead-letter-reason:requestId is missing,dead-letter-cause:InvalidRequestException,dead-letter-topic:borrow-requests,dead-letter-partition:1,dead-letter-offset:0	978-0134685991	{"isbn":"978-0134685991"}
dead-letter-reason:'n' is an invalid start of a value. ...,dead-letter-cause:JsonException,...	978-0132350884	not json at all
```

## Answers

- See `../../ex2_dead_letter_queue/solution/README.md`.
- "Database down" is temporary: the same message works a minute later. In the DLQ it would need a manual replay,
  and later messages for the same book (a return after this borrow) would be handled **before** it – wrong order.
  Stopping (or retrying with a pause) keeps the message and the order. With Quarkus' DLQ every exception counts,
  so a short database outage sends all requests of that minute to the DLQ.
- The offset was not committed, so after the restart the message is processed again and written to the DLQ a
  second time. The DLQ is at-least-once, too; the `dead-letter-offset` header identifies duplicates.

