# Solution – 06_ComplexEvents / ex3 (map-reduce)



## Run

See the test in `../README.md`. Output (shape; the days of open loans depend on today's date):

```
map:1> (anna,1)
map:2> (piotr,1)
...
per-member:1> (anna,4)
per-member:2> (kasia,2)
per-member:1> (marek,2)
per-member:2> (piotr,2)
per-book:1> 978-0201633610 loans=3 total_days=64 avg_days=21.3
per-book:2> 978-0132350884 loans=3 total_days=… avg_days=…      (one loan still open: grows every day)
...
```

Spring in Action has no line: it was never borrowed (a map-reduce only sees keys that occur in the input; SQL
`books LEFT JOIN borrowings` would show it with 0).

## Answers

- Same numbers (anna 4, kasia 2, marek 2, piotr 2). Every `("anna",1)` line of the map output is one input of the
  reduce result `("anna",4)`.
- Without the window, `reduce` emits the running sum after every element: `(anna,1)`, `(anna,2)`, … A stream has no
  end, so an operator cannot wait for "all" values; it updates its result instead.
- An average of averages is wrong when the groups have different sizes, and the reduce may combine the values in any
  grouping. Sum and count are associative; divide once at the end.
- The edge between "map" and "reduce" is a **hash** partition (keyBy) – records cross task (and machine) borders there.
  The parallelism of the reduce operator (here 2) decides the number of reduce tasks; `murmur(key) % parallelism`
  decides which task gets a key.
- When the logic does not fit SQL (complex objects, custom merge of records, ML features), when you need exact
  control over state and types, or to understand what the SQL planner generates.

Status: the Maven build was **not** run when this solution was created (no Maven Central access) –
`docker compose up -d` runs it. The `snapshot` startup mode should make the CDC source end after the snapshot; if
your connector version keeps the job running, the end-of-stream windows never fire – then cancel the job and use
`keyBy().reduce()` without the window (running sums) to see the results.
