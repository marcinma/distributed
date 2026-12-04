# 03_Flink / ex1 – Flink SQL: Top-N and OVER aggregations

**Goal:** answer "which books are in demand?" with three Flink SQL patterns on the `borrow-results` topic of the
Kafka example: a **continuous Top-N**, a **Top-N per time window**, and an **OVER aggregation** (a sliding value
for every single event). You see three different kinds of output: an updating ranking, final per-window rows,
and an append-only stream.



## The three patterns

| Pattern | SQL | Output |
|---------|-----|--------|
| Continuous Top-N | `ROW_NUMBER() OVER (ORDER BY cnt DESC)` on a `GROUP BY` result, `WHERE rn <= 3` | **updating**: books enter / leave the top 3 (`+I`, `-D`, `-U/+U`) |
| Window Top-N | the same, `PARTITION BY window_start, window_end` on a `TUMBLE` result | **final** rows, once per window (watermark) |
| OVER aggregation | `COUNT(*) OVER (PARTITION BY isbn ORDER BY ts RANGE BETWEEN INTERVAL '1' MINUTE PRECEDING AND CURRENT ROW)` | **append-only**: one row per input row |

## Small example

```sql
-- the 2 customers with the most orders, always up to date
SELECT customerid, orders, rn FROM (
  SELECT customerid, orders, ROW_NUMBER() OVER (ORDER BY orders DESC) AS rn
  FROM (SELECT customerid, COUNT(*) AS orders FROM orders GROUP BY customerid)
) WHERE rn <= 2;

-- per order: the customer's order count in the last hour
SELECT id, customerid,
       COUNT(*) OVER (PARTITION BY customerid ORDER BY ts
                      RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) AS orders_last_hour
FROM orders;
```

## Task

1. `KafkaTables`: the `borrow_results` DDL of `LibraryFlinkJob` with its own consumer group.
2. `TopBooksJob` (prefixes `top`, `window-top`, `over`):
   - top 3 books by **requests** (all statuses – a book can be BORROWED only once, but requested many times),
   - top 2 books per 1-minute tumbling window,
   - per request: requests of the same book in the last minute.
3. `docker-compose.yml`: fix the include path; add a helper `requests` that runs the Kafka example's client 30 times
   for random ISBNs (Effective Java more often, plus an unknown ISBN).

### Test

```bash
docker compose up -d
docker compose logs -f build flink-build
docker compose exec jobmanager flink run -d -c com.example.library.TopBooksJob /jobs/library-flink.jar
docker compose run --rm requests
docker compose logs taskmanager-1 taskmanager-2 | grep -E "top|over"
# wait > 1 minute, run requests again -> the previous minute's window-top is printed
docker compose run --rm requests 5
docker compose down -v
```

### Questions

- Follow one book through the `top` output: when do you see `-U/+U`, when `+I/-D`? Why is a continuous Top-N
  expensive for the operator after it?
- Why does `window-top` print nothing until events of the **next** minute arrive?
- `over` prints one line per request, `top` updates rows. Which one could you write to an append-only sink (a log
  file, a plain Kafka topic) without retractions?
- What changes if you use `ROWS BETWEEN 10 PRECEDING AND CURRENT ROW` instead of the `RANGE` interval?

## Solution

`solution/` – complete project (copy of `../../flink` plus the changes in `solution/README.md`).
