# Solution – 02_Avro / ex3 (`ReturnBook` in the Avro service)



## Run

```bash
docker compose up -d
docker compose run --rm client-avro                  # OK: borrowed "Design Patterns"
docker compose run --rm client-return-avro           # OK: returned "Design Patterns" (borrowed=false)
docker compose run --rm client-return-avro           # FAILED: FAILED_PRECONDITION - ... is not borrowed
docker compose run --rm client-return-avro library-server 50051 123   # FAILED: NOT_FOUND - No book with ISBN 123
docker compose down
```

## Answers

- The server does not know the method name and answers `UNIMPLEMENTED`.
- The service names and the bytes are different. A protobuf message cannot be parsed by `AvroMarshaller`
  and the other way round.
- `AvroMarshaller` reads with the reader's own class schema and has **no writer schema** from the other
  side. If the server adds a field to `ReturnRequest` and an old client sends the old bytes, the server
  reads the bytes wrongly or fails. Options: deploy client and server together, send a schema version/id
  with each message and resolve with `new SpecificDatumReader<>(writerSchema, readerSchema)` (ex2), or
  add a new record and a new call instead of changing the old one.


