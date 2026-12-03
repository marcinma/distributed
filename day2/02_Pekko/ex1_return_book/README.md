# 02_Pekko / ex1 – Return a book: new command, new event

**Goal:** the Pekko library can only borrow. Add **return**: a new command `Return` and a new stored
event `BookReturned` in the event-sourced `BookActor`, and a second Kafka topic pair
`return-requests` → `return-results`. You learn the event-sourcing rule *command → check state →
persist event → event handler changes state → reply*.

 Start from a copy of `../../pekko`.

## What you already have

`BookActor` (`../../pekko/library-service/.../BookActor.java`):

```
Borrow  --command handler-->  persist BookBorrowed  --event handler-->  State(borrowed=true)  --> reply BORROWED
```

The **command handler** decides (may reject, may persist events). The **event handler** only changes the
state – it runs again for every stored event when the actor is restarted (replay), so it must not
have side effects and must not reject.

## Small example

```java
public record Renew(String requestId, ActorRef<Reply> replyTo) implements Command { }
public record BookRenewed(String isbn) implements Event { }

.onCommand(Renew.class, (state, cmd) -> state.borrowed()
        ? Effect().persist(new BookRenewed(isbn))
                  .thenReply(cmd.replyTo(), s -> new Reply(Status.RENEWED, "Renewed", title))
        : Effect().reply(cmd.replyTo(), new Reply(Status.NOT_BORROWED, "Not borrowed", title)))

.onEvent(BookRenewed.class, (state, event) -> new State(state.borrowed(), state.renewals() + 1))
```

## Task

1. `BookActor`: command `Return(requestId, replyTo)`, event `BookReturned(isbn)`:
   - unknown ISBN → `NOT_FOUND`
   - not borrowed → `NOT_BORROWED` (no event)
   - otherwise persist `BookReturned`, then reply `RETURNED`
   - event handler: `BookReturned` → `State(false)`
2. `BorrowResult.Status`: add `RETURNED` and `NOT_BORROWED` (return answers use the same JSON shape).
3. `BorrowStream`: subscribe to `borrow-requests` **and** `return-requests`. The topic of the record
   decides the command (`Borrow` / `Return`) and the result topic (`borrow-results` / `return-results`).
4. `docker-compose.yml`: create the two new topics in `kafka-init`. Optional: helper services
   `send` (console producer) and `results` (console consumer) – see the solution.

### Test

```bash
docker compose run --rm build
docker compose up -d                                         # wait for "Kafka stream started" on both nodes
docker compose run --rm client 978-0134685991                # BORROWED
docker compose run --rm send return-requests 978-0134685991  # return it
docker compose run --rm results return-results               # RETURNED
docker compose run --rm client 978-0134685991                # BORROWED again
docker compose run --rm send return-requests 978-0201633610  # NOT_BORROWED

docker compose restart library-1 library-2                   # replay: BookBorrowed, BookReturned, BookBorrowed
docker compose run --rm client 978-0134685991                # ALREADY_BORROWED
docker compose exec postgres psql -U library -d library -c \
  "select persistence_id, sequence_number, event_ser_manifest from event_journal order by ordering"
docker compose down -v
```

### Questions

- The journal of `Book|978-0134685991` now has 3 events. What is the state after the replay, and why?
- Why must the event handler not check "is the book borrowed?" and refuse the event?
- You deploy this version while old events (`BookBorrowed` only) are in the database. Does anything break?
  What if you had **renamed** `BookBorrowed` instead of adding a new event?
- A return request and a borrow request for the same book arrive at the same time on different nodes.
  Can they interfere? (Think about where the `BookActor` lives.)


