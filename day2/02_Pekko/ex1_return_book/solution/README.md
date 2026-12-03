# Solution – 02_Pekko / ex1 (return a book)



## Run

```bash
docker compose up -d
docker compose run --rm client 978-0134685991
docker compose run --rm send return-requests 978-0134685991
docker compose run --rm results return-results
docker compose down -v
```

## Answers

- `State(false)` → `BookBorrowed` → `true` → `BookReturned` → `false` → `BookBorrowed` → `true`: borrowed.
  The state is always "all events applied in order".
- Events are **facts that already happened**. During replay there is nobody to tell about a refusal, and a
  refused event would give a different state than the one the actor had when it stored the event.
  All checks belong in the command handler.
- Nothing breaks: old journals simply contain no `BookReturned`. A rename breaks the replay, because the
  stored manifest (class name) of old events no longer exists. Keep old event classes, or use a Jackson
  migration / event adapter.
- No. Cluster Sharding keeps exactly **one** `BookActor` per ISBN in the cluster, and an actor handles one
  message at a time. Both requests are sent to that one actor and handled one after the other.


