# Solution – 03_REST / ex2 (`POST /books` with validation)



## Endpoints now

| Method | Path | Result |
|--------|------|--------|
| GET | `/books` | 200 + all books |
| GET | `/books/{isbn}` | 200 + book · 404 |
| POST | `/books` | 201 + `Location` + book · 400 invalid · 409 exists |
| PUT | `/books/{isbn}/borrow` | 200 · 404 · 409 already borrowed |
| PUT | `/books/{isbn}/return` | 200 · 404 · 409 not borrowed |
| GET | `/books_etag`, `/books_circuit` | unchanged (see `../../../rest/README.md`) |

## Run

```sh
docker compose up -d build --wait
docker compose up -d library-server --wait
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"978-0135957059","title":"The Pragmatic Programmer"}'

# Follow the Location
curl -s -i http://localhost:8080/books/978-0135957059

# Same again -> 409
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"978-0135957059","title":"The Pragmatic Programmer"}'

# Invalid -> 400 with the list of violations
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"12345","title":""}'

docker compose down
```

## Answers

- `201 Created` says "a new resource exists now". `Location` tells the client its URL, so the client
  does not have to build the URL itself.
- The second `POST` returns `409`, nothing is added twice. It is harmless because the **client** chooses
  the key (ISBN). If the server generated the id, a repeated `POST` would create a duplicate – then you
  need an *idempotency key* header.
- It is gone: the books live in a `ConcurrentHashMap` in memory. 04_Resilience/ex1 stores them in PostgreSQL.


