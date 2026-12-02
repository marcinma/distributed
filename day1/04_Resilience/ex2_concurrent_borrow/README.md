# 04_Resilience / ex2 – Safe borrow under parallel requests

**Goal:** with many users (or many server instances) the same book can be borrowed twice.
In memory, `ConcurrentHashMap.replace(key, old, new)` prevented this. In the database you need the
same guarantee. Fix `borrow`, `returnBook` and `addBook` so that the **database** decides.

Start from your ex1 result or `../ex1_postgres_store/solution`.

## The problem

ex1 does *read → check → write*:

```
request A: SELECT ... borrowed=false        request B: SELECT ... borrowed=false
request A: UPDATE borrowed=true  -> 200     request B: UPDATE borrowed=true  -> 200   (wrong!)
```

Check it: `docker compose run --rm race` sends 20 borrows of one book at the same time.
A correct server answers exactly one `200` and nineteen `409`.

## Small example

Two common fixes:

**A. Conditional update** – check and change in one SQL statement (atomic in the database):

```java
@Transactional
public void renew(String loanId) {
    int rows = LoanEntity.update("renewed = true where loanId = ?1 and renewed = false", loanId);
    if (rows == 0) {
        throw new AlreadyRenewedException(loanId);   // or "not found" – read the row to decide
    }
}
```

**B. Optimistic locking** – a version column; Hibernate adds `WHERE version = ?` to every UPDATE:

```java
@Entity
public class LoanEntity extends PanacheEntityBase {
    @Id public String loanId;
    public boolean renewed;
    @Version public long version;      // needs a column "version" (Flyway V2)
}
// The losing transaction fails at commit with an OptimisticLockException -> map it to 409.
```

## Task

1. Change `BookStore.borrow` and `BookStore.returnBook` to use **one conditional `UPDATE`**
   (Panache: `BookEntity.update("borrowed = true where isbn = ?1 and borrowed = false", isbn)`).
   - 1 row changed → read the book and return it
   - 0 rows changed → read the book: `null` → `BookNotFoundException`, otherwise → `BookAlreadyBorrowedException`
     (or `BookNotBorrowedException` for return)
2. `addBook`: two parallel `POST /books` with the same ISBN can both pass a "does it exist?" check.
   Let the primary key decide: `persistAndFlush()` and map the `PersistenceException` to
   `BookAlreadyExistsException`.

### Test

```bash
docker compose up -d build
docker compose up logs -f build
docker compose up -d library-server
docker compose run --rm race                          # 1 x 200, 19 x 409
docker compose run --rm race 978-0132350884 50        # other book, 50 parallel requests
docker compose down
```

### Questions

- Why is the conditional `UPDATE` safe even with **two server instances**, while `ConcurrentHashMap`
  was only safe inside one JVM?
- When would you choose optimistic locking (B) instead of a conditional update (A)?
- `SELECT ... FOR UPDATE` (pessimistic lock) is a third option.


