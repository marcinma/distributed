# Solution – 02_Pekko / ex3 (C#) – member limit: a saga between two actors



## Run

See the test in `../README.md`. Log (shape):

```
Saga 7c1e…: step 1 ok (reserved), step 2: borrow 978-0134685991
Saga 7c1e…: step 2 failed (ALREADY_BORROWED) -> compensation
MemberActor piotr: release 978-0134685991 (request 7c1e…) -> released
Saga 7c1e…: compensation -> released
```

## Answers

- See `../../ex3_member_saga/solution/README.md`.
- It compensates (releases the slot only if this saga created it) and lets the processor fail, so the request is read
  again. The repeated request: `MemberActor.Reserve` reserves again (or answers "already reserved"), `BookActor` finds
  the `requestId` in its recent list (ex2) and answers `BORROWED` without a new event – the saga ends with BORROWED and
  anna's slot. If the book was **not** borrowed, the repeat simply runs the saga again. Idempotent steps make the
  "compensate and retry" safe.


