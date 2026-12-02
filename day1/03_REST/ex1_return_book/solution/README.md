# Solution – 03_REST / ex1 (`PUT /books/{isbn}/return`)



## Run

```bash
docker compose up -d build --wait
docker compose up -d library-server --wait
docker compose run --rm client                 # borrow 978-0134685991
docker compose run --rm client-return          # HTTP 200, "borrowed":false
docker compose run --rm client-return          # HTTP 409, {"error":"Book 978-0134685991 (Effective Java) is not borrowed"}
docker compose run --rm client-return 123      # HTTP 404
docker compose down
# http://localhost:8080/q/swagger-ui/
```

## Answers

- `409 Conflict`: the request is valid, but it conflicts with the current state of the resource.
  `400 Bad Request` means the request itself is wrong (bad syntax, bad value).
- Yes for the **state**: after one or two calls the book is returned. The **response** differs
  (`200`, then `409`). Clients that retry after a timeout must accept `409` as "already done".
- `PATCH` with a body is more generic (one endpoint for many changes) but hides the business action.
  `/return` makes the action explicit, easy to secure and easy to log.


