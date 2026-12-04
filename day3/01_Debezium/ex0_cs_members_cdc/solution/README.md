# Solution – 05_Debezium / ex1 (C#) – capture a new table: members


## Run

See the test in `../README.md`. `members-mirror` after the update (shape):

```
-- op=u anna
   old: anna     Anna Nowak             anna@example.com     max_loans=3
   anna     Anna Nowak             anna@example.com     max_loans=5
   kasia    Katarzyna Wisniewska   kasia@example.com    max_loans=2
   ...
```

Without Docker for the consumer (Kafka from the compose file on `localhost:9094`):
`dotnet run --project Library.Cdc -- members-mirror`.

## Answers

- See `../../ex1_members_cdc/solution/README.md`.
- `JsonDocument` simply ignores the new column until the code reads it – nothing breaks. A typed record
  (`JsonSerializer.Deserialize<Member>`) also ignores unknown properties by default; it breaks only when a column is
  **removed** or renamed and the record requires it. A schema registry (Avro / JSON Schema) makes such changes visible.

