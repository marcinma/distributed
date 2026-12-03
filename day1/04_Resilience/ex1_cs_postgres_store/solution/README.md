# Solution – 04_Resilience / ex1 (C#) – books in PostgreSQL with EF Core


## Run

```bash
docker compose up -d build --wait
docker compose up -d library-server --wait
docker compose run --rm client                 # borrow 978-0134685991 -> HTTP 200
docker compose restart library-server
docker compose run --rm client                 # HTTP 409: still borrowed after the restart
docker compose exec postgres psql -U library -c "select * from books order by isbn"
docker compose run --rm race                   # often more than one 200 - see ex2
docker compose down                            # add -v to delete the data
```

Without Docker for the server: `docker compose up -d postgres`, then `dotnet run --project Library.Api`
(uses `Host=localhost` from `appsettings.json`).

## Answers

- The endpoints only talk to `BookStore` through its methods and exceptions; the storage is hidden behind them.
- A `DbContext` is not thread-safe and tracks every entity it loaded. As a singleton, parallel requests would
  share it (exceptions, stale data, growing memory). Scoped = one context per request.
- `EnsureCreated` does nothing when the database exists: the new column is missing and queries fail. With
  migrations you add a new migration (`dotnet ef migrations add AddX`), `MigrateAsync()` applies it at start-up.
  Never change a migration that was already applied – add a new one (same rule as Flyway).
- Both requests read `borrowed = false` before one of them writes. Both pass the check, both send
  `UPDATE ... SET borrowed = true` and both answer `200`. The in-memory `TryUpdate` protected one process only.

