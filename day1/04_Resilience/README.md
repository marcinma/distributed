# 04_Resilience – exercises

The REST library from `../03_REST/ex2_add_book` keeps its books in memory. Here it moves to PostgreSQL
and learns to survive restarts, parallel requests and a database outage.

Each exercise folder has a `README.md` (goal, small example, task, test) and a `solution/` folder
with a complete project (Java 25, Quarkus 3.33, Hibernate ORM with Panache, Flyway, PostgreSQL 17).

| Exercise | What you build for the library system | Starts from |
|----------|---------------------------------------|-------------|
| [ex1_postgres_store](ex1_postgres_store/README.md) | `BookStore` in PostgreSQL (Panache + Flyway); data survives restarts | `../03_REST/ex2_add_book/solution` |
| [ex2_concurrent_borrow](ex2_concurrent_borrow/README.md) | Exactly one winner for 20 parallel borrows (conditional `UPDATE`, primary key) | ex1 |
| [ex3_db_down](ex3_db_down/README.md) | Timeout, retry, circuit breaker, fallback, `503` + `Retry-After`, health check | ex2 |

Previous: `../03_REST`. Next: `../05_Kafka`.

Note: `library`/`library` in the Compose files and `application.properties` are local workshop
credentials only. Real environments take them from environment variables or a secret store.
