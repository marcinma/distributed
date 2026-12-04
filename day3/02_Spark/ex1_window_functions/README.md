# 02_Spark / ex1 – Spark SQL window functions

**Goal:** answer library questions that `GROUP BY` alone cannot answer, because you need a value **per row** computed
from **other rows**: rankings with ties, each loan compared with the book's average, days on the shelf between two
loans, running totals per borrower.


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

```java
WindowSpec latestFirst = Window.partitionBy("customer").orderBy(col("order_date").desc());
orders.withColumn("rn", row_number().over(latestFirst)).filter(col("rn").equalTo(1));   // latest order per customer
```

## Task

1. `Loans.register(spark)`: temp views `books`, `borrowings` and `loans` = borrowings + title + `days`
   (loan duration; open loans until `REPORT_DATE`, env, default `2026-11-30`, so results are repeatable).
2. `LoanWindowsMain`, five outputs:
   1. books ranked by loans with `RANK`, `DENSE_RANK`, `ROW_NUMBER` (books never borrowed included),
   2. every loan with `AVG(days) OVER (PARTITION BY isbn)` and the difference,
   3. `LAG(returned_at)`: days a book stayed on the shelf before the next loan,
   4. running total of days per borrower,
   5. latest borrower per book with the **Dataset API** (`Window.partitionBy`, `row_number`).
3. `docker-compose.yml`: service `loan-windows` (like `count-borrowed`).

### Test

```bash
docker compose up -d
docker compose logs -f build          # wait for BUILD SUCCESS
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
- Window functions need all rows of a partition together. What does Spark do for that (look at the
  `Exchange` in `explain()`)? What if one partition (one book) is huge?

## Solution

`solution/` – complete project (copy of `../../spark` plus the changes in `solution/README.md`).
