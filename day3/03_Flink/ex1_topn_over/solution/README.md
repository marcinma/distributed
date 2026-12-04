# Solution – 03_Flink / ex1 (Top-N and OVER aggregations)

Copy of `../../../flink` with these changes:

| File | Change |
|------|--------|
| `src/main/java/com/example/library/KafkaTables.java` | new: `borrow_results` DDL (group id as parameter) |
| `src/main/java/com/example/library/TopBooksJob.java` | new: continuous Top-N, window Top-N, OVER aggregation |
| `library/` | new: copy of the `02_Pekko/ex1_return_book/solution` apps (parent `pom.xml`, `library-service`, `borrow-client`, `db`), unchanged |
| `docker-compose.yml` | project name, Kafka services inline, `postgres` + Pekko `library-service` (one node) from `library/`, `build` in `library/`, topics `return-requests` / `return-results`, `client` and helper `requests` use `library/borrow-client` |

The library apps come from the Pekko solution, so this folder runs on its own (no `../../../kafka` folder needed).
The Pekko service writes the same JSON to `borrow-results` as the Kafka example, so the Flink DDL is unchanged.
Note: borrowed books are stored in PostgreSQL (volume `pekko-pgdata`); `docker compose down -v` resets them.

The base job `LibraryFlinkJob` is unchanged (`flink run -d /jobs/library-flink.jar`).

## Run

```bash
docker compose up -d
# wait until both builds are done: docker compose logs -f build flink-build
docker compose exec jobmanager flink run -d -c com.example.library.TopBooksJob /jobs/library-flink.jar
docker compose run --rm requests
docker compose logs taskmanager-1 taskmanager-2
docker compose down -v
```

Output (shape):

```
top:1> +I[978-0134685991, 1, 1]
top:1> -U[978-0134685991, 1, 1]
top:1> +U[978-0134685991, 2, 1]
top:1> +I[978-0201633610, 1, 2]
over:2> +I[2026-11-30T18:50:01.120Z, 978-0134685991, ALREADY_BORROWED, 3]
window-top:1> +I[2026-11-30T18:50, 2026-11-30T18:51, 978-0134685991, 9, 1]
```

## Answers

- `-U/+U` when a book in the top 3 changes its count or rank; `+I` when a book enters, `-D` when it is pushed out.
  The ranking is recomputed on every count change, and each rank change sends retractions downstream – many updates
  for a small change.
- A window result is final when the watermark passes the window end; the watermark (event time − 5 s) moves only with
  new events.
- `over` (append-only: one row per request, never changed) and `window-top` (final rows). `top` needs a sink that
  understands updates (upsert-kafka, a database with a key).
- `ROWS` counts a fixed number of preceding **rows** regardless of their time; `RANGE INTERVAL` uses a time span
  (event time), so the count depends on how many requests happened within that span.

Status: the Maven build was **not** run when this solution was created (no Maven Central access) –
`docker compose up -d` runs it.
