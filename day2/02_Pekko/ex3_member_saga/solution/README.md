# Solution – 02_Pekko / ex3 (member limit, saga between two actors)



## Run

See the test in `../README.md`. Logs (shape):

```
Saga 41aa…: step 1 ok (reserved), step 2: borrow 978-0134685991
BookActor 978-0134685991 on library-1: borrow request 41aa… -> ALREADY_BORROWED
Saga 41aa…: step 2 failed (ALREADY_BORROWED) -> compensation
MemberActor piotr on library-2: release 978-0134685991 (request 41aa…) -> released
```

## Answers

- If anna already has the book, `Reserve` answers "ok, already held" and `Borrow` answers `ALREADY_BORROWED`
  (she has it). A compensation would then **release a loan she really has** – her counter would be wrong.
  The compensation may only undo what the saga itself did.
- anna holds a slot without the book. When the request is read again, `Reserve` is idempotent (already held,
  `newlyReserved=false`), the borrow runs (or is a duplicate) – the saga completes. If step 2 now fails, the
  slot is **not** released (not newly reserved by this run) – a real system stores the saga state
  ("step 1 done by request X") to decide this exactly; here it is a known limit of the example.
- Yes. Sagas have no **isolation**: other requests see the intermediate state. Counter-measures: semantic
  locks ("reserved" vs "borrowed"), short sagas, or the order of steps (check the cheapest / most likely to fail
  first).
- The actor would block its own mailbox while it waits, and two actors waiting for each other could deadlock
  or time out. Actors talk by messages; a separate orchestrator (here `BorrowStream`) runs the steps.
- With LRA a **coordinator service** stores the saga (LRA) and calls `@Compensate` on each participant.
  Here the orchestrator is `BorrowStream`, and Kafka + the event journals keep the state.


