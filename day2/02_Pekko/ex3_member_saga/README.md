# 02_Pekko / ex3 – Member limit: a saga between two actors

**Goal:** a member may have at most **2** books. That rule belongs to the **member**, not to the book,
so you need a second sharded, event-sourced actor: `MemberActor`. A borrow now changes two actors –
often on two different nodes. There is no transaction across actors, so you build a small **saga**:
a sequence of local steps, each with a **compensation** that undoes it if a later step fails.

Start from your ex2 result or `../ex2_idempotent_commands/solution`.

## The saga

```
BorrowStream (orchestrator)
  1. MemberActor(anna).Reserve(isbn)   ok?  no  -> answer LIMIT_REACHED (nothing to undo)
                                         yes
  2. BookActor(isbn).Borrow            ok?  yes -> answer BORROWED (done)
                                         no / timeout
  3. MemberActor(anna).Release(isbn)   = compensation of step 1, then answer the book's status
```

Between step 1 and step 3 the system is **temporarily inconsistent** (anna holds a slot for a book she
did not get). Sagas give *eventual* consistency, not isolation.

## Small example

```java
// Orchestrator: steps as CompletionStages, compensation on failure
return account.<Reply>ask(r -> new Reserve(orderId, amount, r), timeout)
    .thenCompose(reserved -> !reserved.ok()
        ? CompletableFuture.completedFuture(Result.REJECTED)
        : stock.<Reply>ask(r -> new Take(orderId, item, r), timeout)
              .thenCompose(taken -> taken.ok()
                  ? CompletableFuture.completedFuture(Result.DONE)
                  : account.<Reply>ask(r -> new Unreserve(orderId, amount, r), timeout)   // compensation
                           .thenApply(x -> Result.OUT_OF_STOCK)));
```

Every step and every compensation must be **idempotent**: after a crash the saga may be repeated.

## Task

1. `MemberActor` (sharded, event sourced, entity type `Member`):
   - `Reserve(requestId, isbn)`: already holds this ISBN → ok (idempotent); 2 books → refuse;
     otherwise persist `LoanReserved` → ok. The reply says whether **this** call created the slot.
   - `Release(requestId, isbn)`: holds it → persist `LoanReleased`; otherwise just ok (idempotent).
2. `LibraryMain`: `sharding.init(...)` for `MemberActor`.
3. `BorrowRequest`: new optional field `memberId`. Without it, the borrow works as before.
4. `BorrowStream`: for a borrow with `memberId` run the saga above. Only compensate if step 1 really
   created the slot. A successful **return** with `memberId` releases the slot.
5. `BorrowResult.Status`: `LIMIT_REACHED`.
6. `borrow-client`: optional second argument `memberId`; add the new statuses to its `BorrowResult`
   (otherwise it cannot read the answers).

### Test

```bash
docker compose run --rm build
docker compose up -d library-1 library-2
docker compose run --rm client 978-0134685991 anna        # BORROWED
docker compose run --rm client 978-0132350884 anna        # BORROWED
docker compose run --rm client 978-0201633610 anna        # LIMIT_REACHED
docker compose run --rm client 978-0134685991 piotr       # ALREADY_BORROWED – piotr's slot released again
docker compose logs library-1 library-2 | grep -i "saga\|MemberActor"
docker compose run --rm send return-requests 978-0134685991 r-1 anna   # RETURNED, anna has 1 book
docker compose run --rm client 978-0201633610 anna        # BORROWED
docker compose down -v
```

### Questions

- Why does `MemberActor.Reserve` tell the saga whether it **created** the slot? What goes wrong without
  that, when anna borrows a book she already has?
- The node crashes after step 1 and before step 2. What does the system look like, and what happens when
  the request is read from Kafka again?
- piotr asked for a borrowed book. For a short time piotr held a slot. Could another request of piotr
  have got `LIMIT_REACHED` because of it? Which saga property is this (the "I" of ACID)?
- Why can't `BookActor` simply ask `MemberActor` and wait inside its command handler?
- Compare with 04_DistributedTransactions/ex1 (LRA): who plays the role of the coordinator there and here?


