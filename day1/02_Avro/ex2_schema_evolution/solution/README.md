# Solution – 02_Avro / ex2 (writer schema vs. reader schema)

Run:

```bash
docker compose run --rm demo
docker compose down
```

## Expected result

| Case | Compatibility | Decode |
|------|---------------|--------|
| 1. v1 data → v2 reader | `COMPATIBLE` | OK – `name` from `title` (alias), `author = "unknown"`, `tags = []` |
| 2. v2 data → v1 reader | `INCOMPATIBLE` – reader field `title` not in writer, no default | fails |
| 3. v1 data → v2-bad reader | `INCOMPATIBLE` – reader field `author` not in writer, no default | fails |

## Answers

- Case 2 and 3 fail: the reader needs a field that the writer did not write, and the reader has no
  default for it. Case 1 works because the v2 field `name` lists `title` in `aliases`.
- Add `"aliases": ["name"]` to `title` in v1 (or a default). That means changing and redeploying the old
  service – in production you usually cannot. Rule: **never rename a field that old readers still need**;
  add a new field instead and keep the old one for a while.
- Protobuf: a rename is free for binary data (only the number is sent) but breaks JSON.
  Avro: a rename breaks reading unless the reader has an alias.

