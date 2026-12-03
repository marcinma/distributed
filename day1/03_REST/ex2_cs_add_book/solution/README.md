# Solution – 03_REST / ex2 (C#) – `POST /books` with validation



## Run

```bash
docker compose run --rm build
docker compose up -d library-server --wait
docker compose run --rm client-add                     # 201 Created, Location: /books/978-0135957059
docker compose run --rm client-add                     # 409
docker compose run --rm client-add 12345 ""            # 400 problem+json with "errors"
docker compose down
```

400 body (shape):

```json
{"type":"https://tools.ietf.org/html/rfc9110#section-15.5.1","title":"One or more validation errors occurred.",
 "status":400,"errors":{"Isbn":["isbn must look like 978-0135957059"],"Title":["title is required"]}}
```

## Answers

- See `../../ex2_add_book/solution/README.md`.
- ASP.NET Core answers with *Problem Details* (`application/problem+json`, RFC 9457, earlier RFC 7807) –
  a standard format that many clients understand. The Quarkus body is Quarkus-specific.
- With `string` (not nullable) a missing `title` can fail earlier, in the JSON reader, with a less clear
  message; with `string?` the `[Required]` check reports it like every other field error.

