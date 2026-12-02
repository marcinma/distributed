# Solution – 05_Kafka / ex2 (poison messages and a dead letter queue)



## Run

See the test in `../README.md`. The DLQ consumer shows something like:

```
dead-letter-reason:requestId is missing,dead-letter-topic:borrow-requests,dead-letter-partition:1,dead-letter-offset:0,...	978-0134685991	{"requestId":null,"isbn":"978-0134685991"}
```

(The exact header list depends on the SmallRye Reactive Messaging version.)

## Answers

- With `fail`, the channel stops before the offset of the broken message is committed. After a restart
  the service reads the **same** broken message again and stops again – a "poison message" blocks the
  partition until somebody removes it or skips the offset.
- Usually the team that owns the service: an alert on "DLQ not empty", then fix the sender or the code,
  and **replay** the fixed messages into the original topic, or archive them for analysis.
- No. `NOT_FOUND` is a valid business answer the client is waiting for. The DLQ is for messages that
  cannot be processed at all.
- `ignore` logs the error and goes on – the message is lost. `dead-letter-queue` also goes on, but keeps the
  message (with the reason) in a topic, so nothing is lost.


