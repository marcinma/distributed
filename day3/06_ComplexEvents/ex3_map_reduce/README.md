# 06_ComplexEvents / ex3 – Map-reduce on the same data

**Goal:** the classic **map-reduce** model – *map* every record to key/value pairs, *shuffle* by key, *reduce* the
values of one key – with Flink, on the same `borrowings` table. Source: the CDC table in startup mode
**`snapshot`** – Flink reads the table once and the source **ends**, so the job ends like a MapReduce job.
Two jobs in one: loans per member, and average loan length per book.


## Map-reduce in 3 steps

```
map:      row (id=1, isbn=978-0132350884, borrower=anna, ...)   ->  ("anna", 1)
shuffle:  keyBy(borrower): all pairs of "anna" go to the same task (over the network)
reduce:   ("anna", 1) + ("anna", 1) -> ("anna", 2) ... -> ("anna", 4)
```

- `reduce` must be **associative**: the order of combining does not matter. Sums and counts are; an average is not –
  so reduce `(sum, count)` and divide at the end.
- Flink reduces **incrementally** (it keeps one value per key) – the same idea as a *combiner* in Hadoop.
- On a stream, `keyBy().reduce()` prints every intermediate sum. `window(GlobalWindows.createWithEndOfStreamTrigger())`
  fires once per key **at the end of the input** – one final result per key.

## Small example

```java
DataStream<Tuple2<Long, Long>> ordersPerCustomer = orders
        .map(o -> Tuple2.of(o.customerId, 1L))
        .returns(Types.TUPLE(Types.LONG, Types.LONG))      // lambda: tell Flink the generic types
        .keyBy(t -> t.f0, Types.LONG)
        .window(GlobalWindows.createWithEndOfStreamTrigger())
        .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));
ordersPerCustomer.print("per-customer");
```

## Task

1. `MapReduceJob`: CDC table `borrowings` with `scan.startup.mode=snapshot` (own slot); `toChangelogStream`, keep `+I`.
2. Map-reduce 1: `(borrower, 1)` → `keyBy` → end-of-stream window → `reduce` (sum). Also print the map output.
3. Map-reduce 2: `(isbn, days, 1)` where days = `returned_at − borrowed_at` (or until now) → `reduce` (sum days, sum
   count) → map to "isbn loans=… total_days=… avg_days=…".
4. Run it **without** `-d`: `flink run` waits until the job is finished.

### Test

```bash
docker compose up -d
docker compose exec jobmanager flink run -c com.example.library.MapReduceJob /jobs/library-flink-cdc.jar
docker compose logs taskmanager-1 taskmanager-2 | grep -E "map|per-member|per-book"
docker compose exec jobmanager flink list -a           # the job is FINISHED
docker compose run --rm sql "SELECT borrower, COUNT(*) FROM borrowings GROUP BY borrower ORDER BY borrower"
docker compose down -v
```

### Questions

- Compare `per-member` with the SQL result. Which line of the map output belongs to which reduce result?
- Remove the `window(...)` line. What is printed now, and why is that the normal behaviour of a stream?
- Why is the average computed as `(sum of days, count)` and not by reducing averages?
- Where is the "shuffle" in the Flink web UI (job graph)? What decides how many reduce tasks run?
- The same result in Flink SQL is one `GROUP BY`. When would you still write map/keyBy/reduce yourself?
  (See also 02_Spark/ex2: the same with Spark RDDs.)

## Solution

`solution/` – complete project (copy of `../ex1_busy_member/solution` plus the changes in `solution/README.md`).
