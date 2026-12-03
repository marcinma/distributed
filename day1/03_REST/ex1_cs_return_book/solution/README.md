# Solution – 03_REST / ex1 (C#) – minimal API with `PUT /books/{isbn}/return`



## Run

```bash
docker compose run -d build 
docker compose up -d library-server --wait
docker compose run --rm client                 # borrow 978-0134685991
docker compose run --rm client-return          # HTTP 200, "borrowed":false
docker compose run --rm client-return          # HTTP 409, {"error":"Book 978-0134685991 (Effective Java) is not borrowed"}
docker compose run --rm client-return 123      # HTTP 404
docker compose down
# http://localhost:8080/swagger
```

## Answers

- See `../../ex1_return_book/solution/README.md` – the HTTP design is the same.
- `IResult` tells OpenAPI nothing; with `Results<...>` the possible status codes and body types are in the
  method type, so the document shows 200 / 404 / 409 with their schemas (like `@APIResponse` in Java).
- After one lucky call the circuit closes and full traffic hits a dependency that may still be broken; it
  opens again quickly (flapping). More trial calls give more confidence.
- `string.GetHashCode()` is randomised per process: after a restart (or on another instance) the same list
  has another ETag, so caches never match. A content hash (SHA-256) is the same everywhere.


