# Solution – 03_REST / ex3 (C#) – typed HTTP client with an ETag cache



## Run

```bash
docker compose run  build
docker compose up -d library-server --wait
docker compose run --rm library-client 5 978-0134685991
docker compose down
```

Example output (the 200/304 order is random):

```
== GET /books_etag x 5
  1. HTTP 304  RELOAD  ETag "5c1e…"   5 books, 0 borrowed     <- 304 but nothing cached yet
  2. HTTP 200  FRESH   ETag "5c1e…"   5 books, 0 borrowed
  3. HTTP 304  CACHE   ETag "5c1e…"   5 books, 0 borrowed
  ...
== PUT /books/978-0134685991/borrow
  HTTP 200  {"isbn":"978-0134685991","title":"Effective Java","borrowed":true}

== GET /books_etag x 5
  1. HTTP 304  RELOAD  ETag "9a07…"   5 books, 1 borrowed     <- other ETag: our copy was old
  2. HTTP 304  CACHE   ETag "9a07…"   5 books, 1 borrowed
```

Without Docker (server running on localhost:8080): `dotnet run --project Library.Client -- 5 978-0134685991`.

## Answers

- The old list ("0 borrowed") although the book is borrowed. Comparing the ETag of the `304` with the
  stored ETag detects this.
- The response holds the connection (and its buffers); without `Dispose` it is not given back to the pool.
  A new `HttpClient` per call opens new sockets each time; under load the machine runs out of ports.
- It pools and recycles the message handlers (connections are reused, but DNS changes are picked up after
  the handler lifetime), applies the configuration (base address, timeouts) in one place, and lets you add
  handlers (logging, resilience) to every request.

