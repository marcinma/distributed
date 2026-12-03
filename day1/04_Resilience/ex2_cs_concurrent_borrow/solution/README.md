# Solution – 04_Resilience / ex2 (C#) – safe borrow under parallel requests


## Run

```bash
docker compose up -d build --wait
docker compose up -d library-server --wait
docker compose run --rm client
docker compose run --rm race          # expected: "1 200" and "19 409"
docker compose run --rm race 978-0132350884 50
docker compose down
```

## Answers

- The database holds a row lock during the `UPDATE` and checks `borrowed = false` again on the locked row. This
  works for every client of the database – one process or ten. `ConcurrentDictionary` only protects threads of
  one process.
- Optimistic concurrency fits entities with many fields that are changed with *read → edit → save* (forms, long
  user workflows) and rare conflicts. The conditional update fits a simple state change, needs no extra column
  and has no failed commits.
- The tracked entity is not updated: it still shows the old value, and a later `SaveChangesAsync` could even write
  old values back. Read again (or use `AsNoTracking`) after `ExecuteUpdateAsync`.
- With raw SQL: `db.Books.FromSql($"SELECT * FROM books WHERE isbn = {isbn} FOR UPDATE")` inside an explicit
  transaction (`db.Database.BeginTransactionAsync()`). It blocks other transactions until commit; under load the
  connection pool fills up and timeouts start (see ex3). Keep such locks short.

