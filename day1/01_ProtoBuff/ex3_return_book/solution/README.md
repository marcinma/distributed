# Solution – 01_ProtoBuff / ex3 (gRPC `ReturnBook`)


## Run

```bash
docker compose up -d build --wait                                 
docker compose up -d library-server --wait  
docker compose run --rm client-return                 # FAILED: FAILED_PRECONDITION - ... is not borrowed
docker compose run --rm client                        # borrow 978-0134685991
docker compose run --rm client-return                 # OK: returned "Effective Java" (borrowed=false)
docker compose run --rm client-return library-server 50051 123   # FAILED: NOT_FOUND - No book with ISBN 123
docker compose down
```

## Answers

- `put` would overwrite the value without checking it. With `replace(key, expected, new)` only one of two
  parallel calls wins; the second one sees a changed value and gets `FAILED_PRECONDITION`.
- The Avro client uses its own service `library.LibraryServiceAvro`. Adding a call to
  `library.LibraryService` does not change the Avro service, so nothing breaks.
- An old client sees the same `ListBooks` answer. The new call does not change any message it uses.


