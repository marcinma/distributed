# Solution – 04_Resilience / ex2 (safe borrow under parallel requests)

Copy of `../../ex1_postgres_store/solution`. Only one file changes:

| File | Change |
|------|--------|
| `src/main/java/com/example/library/BookStore.java` | `borrow` / `returnBook`: one conditional `UPDATE`; `addBook`: `persistAndFlush` + primary key → 409 |

## Run

```bash
docker compose up -d build
docker compose up logs -f build
docker compose up -d library-server
docker compose run --rm client
docker compose run --rm race          # expected: "1 200" and "19 409"
docker compose run --rm race 978-0132350884 50
docker compose down
```

## Answers

- The database holds a row lock during the `UPDATE` and checks `borrowed = false` again on the locked
  row. This works for every client of the database – one JVM or ten. `ConcurrentHashMap` only protects
  threads inside one JVM.
- Optimistic locking fits when an entity has many fields that are changed with *read → edit → save*
  (forms, long user workflows) and conflicts are rare. The conditional update fits a simple state change
  (`borrowed`), needs no extra column and has no failed commits.
- `FOR UPDATE` blocks other transactions until commit. Under high load requests wait in a queue, the
  connection pool fills up and timeouts start (see ex3). Keep such locks short.


