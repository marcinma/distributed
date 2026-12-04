# 05_Debezium / ex1 (C#) – Capture a new table: members






## Debezium event (JSON, no schema)

```
key   {"member_id":"anna"}
value {"before":null,"after":{"member_id":"anna","name":"Anna Nowak",...},
       "source":{"table":"members","lsn":123456,"txId":789,...},"op":"r","ts_ms":...}
op: r = snapshot read, c = INSERT, u = UPDATE, d = DELETE
```

## Small example

```csharp
consumer.Subscribe("library.public.authors");
var record = consumer.Consume(ct);
using var doc = JsonDocument.Parse(record.Message.Value);
var op = doc.RootElement.GetProperty("op").GetString();
var after = doc.RootElement.GetProperty("after");           // JsonValueKind.Null for a delete
if (op == "d") authors.Remove(record.Message.Key);
else authors[record.Message.Key] = after.Clone();
```

## Task

**A – the C# consumers** (project `Library.Cdc`, console app, package `Confluent.Kafka`)

1. `ChangeEvent.Parse(key, value, ...)` with `JsonDocument`; helpers for columns (`Text`, `IsNull`, `Time` –
   `time.precision.mode=connect`: timestamps are milliseconds since 1970).
2. `CdcConsumer.Run(...)`: a new consumer group per run, `AutoOffsetReset.Earliest`, no commits (always from the
   beginning, like Spark with a new checkpoint), Ctrl+C stops.
3. Commands `change-log`, `borrow-stats`, `books-mirror` (same rules as the Java examples).
4. Compose: `build` with the .NET SDK image; one service per command (image `mcr.microsoft.com/dotnet/runtime:10.0`).

**B – members**

5. `db/03-members.sql`: table `members` (`member_id` primary key, `name`, `email`, `max_loans` default 2),
   `REPLICA IDENTITY FULL`, four rows (`anna`, `kasia`, `marek`, `piotr`).
6. Add `public.members` to `table.include.list`.
7. Command `members-mirror`: like `books-mirror`, for members; print the old row on an update. Compose service.

### Test

```bash
docker compose run --rm build
docker compose up -d
docker compose logs connect-init                        # connector RUNNING
docker compose run --rm members-mirror                  # snapshot: 4 members (op r)

# second terminal
docker compose exec postgres psql -U library -d library -c "UPDATE members SET max_loans = 5 WHERE member_id = 'anna'"
docker compose exec postgres psql -U library -d library -c "INSERT INTO members VALUES ('ola', 'Ola Zielinska', 'ola@example.com', 2)"
docker compose exec postgres psql -U library -d library -c "DELETE FROM members WHERE member_id = 'ola'"
docker compose run --rm borrow-stats                    # Ctrl+C to stop
docker compose down
```

### Questions

- Same as `../ex1_members_cdc`: existing rows of a new table, the Kafka key, a new column `phone`, personal data.
- The C# consumer reads the JSON as `JsonDocument` and not as a typed record. What happens with each approach when the
  table gets a new column?


