# Solution – 03_REST / ex3 (typed REST client with an ETag cache)



## Run

```bash
docker compose up -d build --wait
ocker compose logs -f build
docker compose up -d library-server --wait

docker compose run --rm client 5 978-0134685991
docker compose down
```

Example output (the 200/304 order is random):

```
== GET /books_etag x 5
  1. HTTP 304  RELOAD  ETag "5c1e…"  5 books, 0 borrowed     <- 304 but nothing cached yet
  2. HTTP 200  FRESH   ETag "5c1e…"  5 books, 0 borrowed
  3. HTTP 304  CACHE   ETag "5c1e…"  5 books, 0 borrowed
  ...
== PUT /books/978-0134685991/borrow
  HTTP 200  {"isbn":"978-0134685991","title":"Effective Java","borrowed":true}

== GET /books_etag x 5
  1. HTTP 304  RELOAD  ETag "9a07…"  5 books, 1 borrowed     <- other ETag: our copy was old
  2. HTTP 304  CACHE   ETag "9a07…"  5 books, 1 borrowed
```

## Answers

- It would show the old list: "0 borrowed", although the book is borrowed. Comparing the ETag of the
  `304` with the stored ETag detects this.
- The `Response` holds the HTTP connection. If it is not closed, the connection is not returned to the
  pool, and after some calls the client blocks or fails.



