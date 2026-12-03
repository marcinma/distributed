# 02_Pekko / ex1 (C#) – Akka.NET: return a book with a new command and a new event



## Pekko → Akka.NET



The Kafka processors now ask actors; the REST API still uses the `books` table (two separate states, on purpose).

## Small example

```csharp
public sealed record Renew(string Isbn, string RequestId) : IBookCommand;
public sealed record BookRenewed(string Isbn);

Command<Renew>(cmd =>
{
    if (!_state.Borrowed) { Sender.Tell(new BookReply("NOT_BORROWED", "Not borrowed", _title)); return; }
    Persist(new BookRenewed(_isbn), evt =>                    // stored in PostgreSQL first ...
    {
        Apply(evt);                                            // ... then the state changes ...
        Sender.Tell(new BookReply("RENEWED", "Renewed", _title));   // ... then the answer
    });
});
Recover<BookRenewed>(Apply);                                   // replay after a restart: state only, no checks
private void Apply(BookRenewed _) => _state = _state with { Renewals = _state.Renewals + 1 };
```

## Task

**A – the Akka.NET library** (packages `Akka.Cluster.Hosting`, `Akka.Persistence.Sql.Hosting`)

1. `BookActor` (entity id = ISBN, `PersistenceId = "Book|<isbn>"`): command `Borrow` → `NOT_FOUND` / `ALREADY_BORROWED`
   / persist `BookBorrowed` → `BORROWED`. `BookMessageExtractor` (ISBN → entity, 30 shards).
2. `AkkaSetup.AddLibraryActors`: remoting, cluster (seed nodes), SQL persistence (PostgreSQL), shard region.
3. Kafka processors: ask the shard region (`IRequiredActor<BookActor>`); start reading only when the node is cluster
   member `Up`.
4. Compose: two nodes `library-1` (8081) and `library-2` (8082) with `Akka__Host`, `Akka__SeedNodes__0/1`.

**B – return**

5. Command `Return`, event `BookReturned`: unknown → `NOT_FOUND`, not borrowed → `NOT_BORROWED` (no event), otherwise
   persist `BookReturned` → `RETURNED`. Replay: `BookReturned` → `Borrowed = false`.
6. `ReturnProcessor` asks the actor. Helpers `send` and `results`.

### Test

```bash
docker compose run --rm build 
docker compose up -d library-2 --wait                          # wait for "cluster member Up" on both nodes
docker compose run --rm kafka-client 978-0134685991            # BORROWED
docker compose run --rm send return-requests 978-0134685991    # return it
docker compose run --rm results return-results                 # RETURNED
docker compose run --rm kafka-client 978-0134685991            # BORROWED again
docker compose run --rm send return-requests 978-0201633610    # NOT_BORROWED

docker compose restart library-1 library-2                     # replay: BookBorrowed, BookReturned, BookBorrowed
docker compose run --rm kafka-client 978-0134685991            # ALREADY_BORROWED
docker compose logs library-1 library-2 | grep "BookActor"     # on which node does each book live?
docker compose exec postgres psql -U library -c "\dt"          # the journal tables of Akka.Persistence.Sql
docker compose down -v
```

### Questions

- Same as `../ex1_return_book`: the state after the replay of 3 events, why the event handler must not refuse,
  adding vs. renaming an event type, a borrow and a return at the same time on different nodes.
- Akka.NET stores the events as JSON with the .NET **type name** as manifest. What happens to old events if you move
  `BookBorrowed` to another namespace?
- The Kafka processors and the REST API now have different states for the same book. Which one would you keep in a
  real system?


