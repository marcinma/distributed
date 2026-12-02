# Solution – 01_ProtoBuff / ex2 (schema evolution)

Run:

```bash
docker compose run --rm demo
docker compose down
```

What you should see:

1. v1 reads v2 bytes: `isbn` and `title` are correct, `is_borrowed` is `false`,
   unknown fields are `[4, 5, 6]`.
2. v2 reads v1 bytes: `author` is empty, `tags` is `[]`, `state` is `BOOK_STATE_UNSPECIFIED`,
   unknown fields are `[3]`.
3. After the round trip through v1, `author`, `tags` and `state` are still there.

Answers to the questions:

- `BOOK_STATE_UNSPECIFIED` means "the sender did not know this field". The new service must not
  treat it as `AVAILABLE`. Typical options: keep the old value from its own database, or reject the
  request until all clients are updated.
- `reserved` makes `protoc` fail if somebody adds a field with number 3 or name `is_borrowed` later.
  Old clients still send a `bool` with number 3.



