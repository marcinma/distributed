# Solution – 04_Resilience / ex3 (C#) – the database is down

Copy of `../../ex2_cs_concurrent_borrow/solution` with these changes:

| File | Change |
|------|--------|
| `Library.Api/Library.Api.csproj` | `Microsoft.Extensions.Diagnostics.HealthChecks.EntityFrameworkCore` |
| `Library.Api/appsettings.json` | `Timeout=2;Command Timeout=5` in the connection string |
| `Library.Api/DbResilience.cs` | new: pipelines `db-read` / `db-write` (retry → circuit breaker → timeout), `IsDatabaseProblem`, state, last copy |
| `Library.Api/HealthResponse.cs` | new: JSON body for `/health/*` (`status`, `checks`) |
| `Library.Api/Program.cs` | pipelines + health checks registered; `GET /books`, `POST /books`, borrow, return with fallback; `/health/ready`, `/health/live` |
| `docker-compose.yml` | project name, timeouts in `ConnectionStrings__Library` |

`GET /books/{isbn}`, `/books_etag` and `/books_circuit` are unchanged (no database resilience).

## Run

See the test in `../README.md`. Output (shape):

```
$ curl -s http://localhost:8080/health/ready
{"status":"DOWN","checks":[{"name":"database","status":"DOWN","data":{"error":"...","duration":"00:00:02.0..."}}]}

$ curl -s -i -X PUT http://localhost:8080/books/978-0134685991/borrow
HTTP/1.1 503 Service Unavailable
Retry-After: 10
{"error":"Database not reachable, try again later"}
```

## Answers

- See `../../ex3_db_down/solution/README.md` (same design): unknown after a timeout, retry first then the breaker
  counts every attempt, no retry while OPEN; `GET /books/{isbn}` answers `500`; each instance has its own copy.
- The validation filter of `AddValidation()` runs **before** the handler. An invalid body never reaches the
  pipeline, so it cannot be retried or counted. (In Java the violation was an exception inside the guarded call.)
- The timeout strategy returns `TimeoutRejectedException` only when the callback stops. A method that ignores the
  token keeps running (and keeps its connection) – Polly cannot kill it. Pass the token through to every
  `ToListAsync(ct)` / `SaveChangesAsync(ct)` / `ExecuteUpdateAsync(..., ct)`.

Difference to Java: Polly's half-open state lets **one** trial call through; one success closes the circuit
(MicroProfile used `successThreshold = 2`).

Status: not built when this solution was created (no access to nuget.org). The exception types that Npgsql /
EF Core throw for a stopped or paused database are covered by `IsDatabaseProblem` (assumption: `NpgsqlException`,
also wrapped in `DbUpdateException` / `InvalidOperationException`). If a case still ends with `500`, check the
server log for the exception type and add it there.
