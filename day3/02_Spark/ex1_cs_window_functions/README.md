# 02_Spark / ex1 (C#) – SQL window functions

**Goal:** answer library questions that `GROUP BY` alone cannot answer, because you need a value **per row** computed
from **other rows**: rankings with ties, each loan compared with the book's average, days on the shelf between two
loans, running totals per borrower.

In C# the analytics engine is **DuckDB** (`DuckDB.NET`): an in-process SQL engine, like Spark in local mode – it runs
joins, aggregations and window functions in this process on all CPU cores. It reads the PostgreSQL tables with its
`postgres` extension (`ATTACH ... (TYPE postgres)`).



## Window functions in one picture

```
GROUP BY isbn            -> one row per book (rows are merged)
AVG(days) OVER (PARTITION BY isbn)
                         -> every loan keeps its row, gets the average of its book next to it
... OVER (PARTITION BY isbn ORDER BY borrowed_at)
                         -> ordered window: LAG/LEAD (previous/next row), running SUM, ROW_NUMBER
```

| Function | Result for loans 3, 3, 2, 2, 0 |
|----------|------------------------------|
| `ROW_NUMBER()` | 1, 2, 3, 4, 5 (always unique) |
| `RANK()` | 1, 1, 3, 3, 5 (gap after a tie) |
| `DENSE_RANK()` | 1, 1, 2, 2, 3 (no gap) |

## Small example

```sql
SELECT customer, order_date, amount,
       SUM(amount) OVER (PARTITION BY customer ORDER BY order_date
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
       LAG(order_date) OVER (PARTITION BY customer ORDER BY order_date)    AS previous_order,
       RANK() OVER (ORDER BY amount DESC)                                  AS rank_by_amount
FROM orders;
```

```csharp
// latest order per customer with LINQ: GroupBy = PARTITION BY, OrderByDescending + First = ROW_NUMBER() = 1
var latest = orders.GroupBy(o => o.Customer)
                   .Select(g => g.OrderByDescending(o => o.OrderDate).First());
```

## Task

1. `Loans.Register(db)`: view `loans` = borrowings + title + `days` (loan duration with `date_diff('day', …)`;
   open loans until `REPORT_DATE`, env, default `2026-11-30`, so results are repeatable). `Db.Open()` already
   creates the views `books` and `borrowings`.
2. `LoanWindows` (command `loan-windows`), five outputs:
   1. books ranked by loans with `RANK`, `DENSE_RANK`, `ROW_NUMBER` (books never borrowed included),
   2. every loan with `AVG(days) OVER (PARTITION BY isbn)` and the difference,
   3. `LAG(returned_at)`: days a book stayed on the shelf before the next loan,
   4. running total of days per borrower,
   5. latest borrower per book with **LINQ** (`GroupBy`, `OrderByDescending`, `First`, `Average`).
3. `docker-compose.yml`: service `loan-windows` (like `count-borrowed`).

### Test

```bash
docker compose run --rm build          # dotnet publish -> out/
docker compose up -d
docker compose run --rm loan-windows
docker compose down
```

Check by hand (sample data in `db/02-data.sql`): Clean Code and Design Patterns have 3 loans (rank 1), Effective Java
and Head First Design Patterns 2 (rank 3, dense rank 2), Spring in Action 0 (rank 5, dense rank 3).
anna's running total ends at 74 days.

### Questions

- What is the difference between `AVG(days) ... GROUP BY isbn` and `AVG(days) OVER (PARTITION BY isbn)`?
- Why is `idle_days` empty for the first loan of each book?
- Without `ORDER BY` in the window, what would `SUM(days) OVER (PARTITION BY borrower)` return?
- Window functions need all rows of a partition together. Look at the plan (`Db.Explain(db, "<query 4>")`): which
  operator collects and sorts the rows? What if one partition (one book) is huge – and what would a distributed
  engine have to do first?

## Solution

`solution/` – complete project, see `solution/README.md`.
