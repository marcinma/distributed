# 02_Pekko / ex3 (C#) – Member limit: a saga between two actors



Start from your ex2 (C#) result or `../ex2_cs_idempotent_commands/solution`.

## The saga

```
BorrowProcessor (orchestrator)
  1. MemberActor(anna).Reserve(isbn)   ok?  no  -> answer LIMIT_REACHED (nothing to undo)
                                         yes
  2. BookActor(isbn).Borrow            ok?  yes -> answer BORROWED (done)
                                         no / timeout
  3. MemberActor(anna).Release(isbn)   = compensation of step 1, then answer the book's status
```

Between step 1 and step 3 the system is **temporarily inconsistent** (anna holds a slot for a book she did not get).
Sagas give *eventual* consistency, not isolation.

## Small example

```csharp
// Orchestrator: steps with await, compensation on failure
var reserved = await account.Ask<Reply>(new Reserve(accountId, orderId, amount), timeout);
if (!reserved.Ok) return Result.Rejected;

var taken = await stock.Ask<Reply>(new Take(item, orderId), timeout);
if (taken.Ok) return Result.Done;

await account.Ask<Reply>(new Unreserve(accountId, orderId, amount), timeout);     // compensation
return Result.OutOfStock;
```

Every step and every compensation must be **idempotent**: after a crash the saga may be repeated.

## Task

1. `MemberActor` (sharded, event sourced, type `Member`, `MemberMessageExtractor`):
   - `Reserve(memberId, requestId, isbn)`: already holds this ISBN → ok (idempotent); 2 books → refuse; otherwise
     persist `LoanReserved` → ok. The reply says whether **this** call created the slot (`NewlyReserved`).
   - `Release(memberId, requestId, isbn)`: holds it → persist `LoanReleased`; otherwise just ok (idempotent).
2. `AkkaSetup`: a second `WithShardRegion<MemberActor>(...)`; `ActorProcessor`: the `MemberActor` region.
3. `BorrowRequest` / `ReturnRequest`: optional `MemberId`. Without it, the borrow works as before.
4. `BorrowProcessor`: for a borrow with `MemberId` run the saga. Only compensate if step 1 really created the slot.
   `ReturnProcessor`: a successful return with `MemberId` releases the slot.
5. `BorrowStatus.LimitReached` (`"LIMIT_REACHED"`).
6. `Library.BorrowClient`: optional second argument `memberId`. Compose helper `send`: optional 4th argument `memberId`.

### Test

```bash
docker compose run --rm build
docker compose up -d library-2 --wait
docker compose run --rm kafka-client 978-0134685991 anna        # BORROWED
docker compose run --rm kafka-client 978-0132350884 anna        # BORROWED
docker compose run --rm kafka-client 978-0201633610 anna        # LIMIT_REACHED
docker compose run --rm kafka-client 978-0134685991 piotr       # ALREADY_BORROWED – piotr's slot released again
docker compose logs library-1 library-2 | grep -i -E "saga|MemberActor"
docker compose run --rm send return-requests 978-0134685991 r-1 anna   # RETURNED, anna has 1 book
docker compose run --rm kafka-client 978-0201633610 anna        # BORROWED
docker compose down -v
```

### Questions

- Same as `../ex3_member_saga`: why `NewlyReserved`, a crash between step 1 and step 2, piotr's short-lived slot (the
  "I" of ACID), why `BookActor` cannot ask `MemberActor` inside its handler, the coordinator in LRA vs. here.
- Step 2 can time out (`AskTimeoutException`) although the book **was** borrowed. What does this solution do, and what
  does the repeated request (same `requestId`) get from `BookActor` and from `MemberActor`?


