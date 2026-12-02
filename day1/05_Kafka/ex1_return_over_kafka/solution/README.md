# Solution – 05_Kafka / ex1 (return a book over Kafka)



## Run

See the test in `../README.md`. Example answer on `return-results`:

```
978-0134685991	{"requestId":"r-1","isbn":"978-0134685991","status":"RETURNED","message":"Returned Effective Java","book":{"isbn":"978-0134685991","title":"Effective Java","borrowed":false}}
```

## Answers

- No. Kafka keeps the order only **inside one partition of one topic**. Two topics are read by two
  consumers, so "return" can be handled before "borrow". If the order matters, put both operations in
  **one** topic (e.g. `book-commands` with a field `action`), keyed by ISBN.
- Each channel has its own Kafka consumer. In one group, a rebalance (e.g. a restart) pauses all its
  members; separate groups keep borrow and return independent and their offsets separate.
- It stays in the topic. When the service starts, it continues from its last committed offset and handles
  the request (with `auto.offset.reset=earliest` also on the very first start).


