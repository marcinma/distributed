# Solution – 02_Spark / ex1 (C#) – window functions



## Run

```bash
docker compose run --rm build
docker compose up -d
docker compose run --rm loan-windows
docker compose down
```

Expected values (sample data, report date 2026-11-30):

| title | loans | rnk | dense_rnk | row_num |
|-------|-------|-----|-----------|---------|
| Clean Code | 3 | 1 | 1 | 1 |
| Design Patterns | 3 | 1 | 1 | 2 |
| Effective Java | 2 | 3 | 2 | 3 |
| Head First Design Patterns | 2 | 3 | 2 | 4 |
| Spring in Action | 0 | 5 | 3 | 5 |

- Average days per book: Clean Code 17.7, Design Patterns 21.7, Effective Java 24.0, Head First Design Patterns 19.5.
- Idle days: Clean Code 16 and 21, Effective Java 38, Design Patterns 4 and 2, Head First Design Patterns 10.
- Running totals: anna 14 → 34 → 59 → 74, kasia 24 → 52, marek 19 → 39, piotr 21 → 40.

## Answers

- `GROUP BY` returns one row per book; `OVER (PARTITION BY)` keeps every loan and adds the book's average to it.
- `LAG` looks at the previous row in the partition; the first loan of a book has none → `NULL`.
- Without `ORDER BY` the window is the whole partition: every row gets the borrower's **total**, not a running total.
- The `WINDOW` operator: it collects the rows, partitions them by the key and sorts each partition. One huge
  partition is processed by one thread (data skew); a window partition cannot be split. A distributed engine must
  first **shuffle** the rows over the network, so that all rows of one key are on the same machine.

Note: `Db.Open()` runs `INSTALL postgres`: DuckDB downloads the extension at the first start of a container
(internet access needed).
