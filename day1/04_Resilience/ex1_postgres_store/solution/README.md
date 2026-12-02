# Solution – 04_Resilience / ex1 (books in PostgreSQL)



## Run

```bash
docker compose up -d build
docker compose logs -f build
docker compose up -d library-server --wait
docker compose run --rm client                 # borrow 978-0134685991 -> HTTP 200
docker compose restart library-server
docker compose run --rm client                 # HTTP 409: still borrowed after the restart
docker compose exec postgres psql -U library -c "select * from books order by isbn"
docker compose run --rm race                   # see question 3
docker compose down                            # add -v to delete the data
```

## Answers

- `LibraryResource` only talks to `BookStore` through its public methods and exceptions. The storage is
  hidden behind them, so it can change without touching the API.
- Flyway skips migrations that are already applied (table `flyway_schema_history`). If you edit an
  applied file, the checksum differs and start-up fails. Never change an applied migration – add `V2__...sql`.



