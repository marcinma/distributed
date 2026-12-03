# Solution – 01_kafka_transactions / ex3 (C#) – one transaction, two topics



## Run

See the test in `../README.md`. `book-events` (committed):

```
978-0201633610	{"eventId":"borrowed-7c1e…","requestId":"7c1e…","isbn":"978-0201633610","type":"BOOK_BORROWED","title":"Design Patterns","at":1796…}
```

## Answers

- See `../../ex3_atomic_two_topics/solution/README.md`.
- The event of the aborted transaction (visible with `read_uncommitted`) and the committed event must be the same
  fact. A new timestamp would make two different-looking events for one borrow; consumers that compare events (or
  rebuild state from them) would see a change that did not happen. The stored outcome makes the retry a true copy.

