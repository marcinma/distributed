# 04_Resilience / ex2 (C#) – Safe borrow under parallel requests

**Goal:** the C# version of `../ex2_concurrent_borrow`. With many users (or many server instances) the same book
can be borrowed twice. In memory, `ConcurrentDictionary.TryUpdate` prevented this. In the database you need the
same guarantee. Fix `BorrowAsync`, `ReturnAsync` and `AddBookAsync` so that the **database** decides.

Start from your ex1 (C#) result or `../ex1_cs_postgres_store/solution`.

## The problem

ex1 does *read → check → write*:

```
request A: SELECT ... borrowed=false        request B: SELECT ... borrowed=false
request A: UPDATE borrowed=true  -> 200     request B: UPDATE borrowed=true  -> 200   (wrong!)
```

Check it: `docker compose run --rm race` sends 20 borrows of one book at the same time.
A correct server answers exactly one `200` and nineteen `409`.

## Small example

**A. Conditional update** – check and change in one SQL statement (EF Core `ExecuteUpdateAsync`, no tracking,
no `SaveChanges`):

```csharp
var rows = await db.Loans
    .Where(l => l.LoanId == loanId && !l.Renewed)
    .ExecuteUpdateAsync(set => set.SetProperty(l => l.Renewed, true));   // UPDATE ... WHERE ... AND renewed = false
if (rows == 0) throw new AlreadyRenewedException(loanId);                 // or "not found" - read the row to decide
```

**B. Optimistic concurrency** – a concurrency token; EF Core adds `WHERE xmin = @old` to every UPDATE:

```csharp
public sealed class LoanEntity
{
    [Key] public required string LoanId { get; set; }
    public bool Renewed { get; set; }
    public uint Version { get; set; }                  // mapped to PostgreSQL's system column xmin
}
modelBuilder.Entity<LoanEntity>().Property(l => l.Version).IsRowVersion();
// The losing SaveChangesAsync throws DbUpdateConcurrencyException -> map it to 409.
```

**Duplicate key** – let the primary key decide and catch the PostgreSQL error code:

```csharp
catch (DbUpdateException e) when (e.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
```

## Task

1. `BorrowAsync` / `ReturnAsync`: **one conditional `UPDATE`** with `ExecuteUpdateAsync`.
   - 1 row changed → read the book and return it
   - 0 rows changed → read the book: `null` → `BookNotFoundException`, otherwise → `BookAlreadyBorrowedException`
     (or `BookNotBorrowedException` for return)
2. `AddBookAsync`: no "exists?" check – `Add` + `SaveChangesAsync`, map the unique violation (`23505`) to
   `BookAlreadyExistsException`.

### Test

```bash
docker compose run --rm build
docker compose up -d library-server --wait
docker compose run --rm race                          # 1 x 200, 19 x 409
docker compose run --rm race 978-0132350884 50        # other book, 50 parallel requests
docker compose down
```

### Questions

- Why is the conditional `UPDATE` safe even with **two server instances**, while `ConcurrentDictionary` was only
  safe inside one process?
- When would you choose optimistic concurrency (B) instead of a conditional update (A)?
- `ExecuteUpdateAsync` does not use the change tracker. What does that mean for an entity of the same book that
  the `DbContext` loaded before?
- `SELECT ... FOR UPDATE` (pessimistic lock) is a third option. EF Core has no LINQ method for it – how would you do it?

## Solution

`solution/` – complete project (copy of `../ex1_cs_postgres_store/solution` plus the changes in `solution/README.md`).
