# Solution – 02_Avro / ex1 (Avro data file)


Run:

```bash
docker compose run --rm demo
docker compose down
```

## Answers

- The file starts with the magic bytes `Obj`, then the metadata `avro.schema` (the full JSON schema,
  readable as text) and `avro.codec` = `deflate`. The records follow in compressed blocks.
- The generic reader takes the writer schema from the file header and builds `GenericRecord`
  objects from it. It needs no class at compile time.
