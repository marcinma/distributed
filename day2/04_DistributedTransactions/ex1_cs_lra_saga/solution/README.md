# Solution – 04_DistributedTransactions / ex1 (C#) – a saga with the LRA coordinator


## Run

See the test in `../README.md`. Logs of the third loan (shape):

```
loan-service    | LRA 0_ffff0a: start - member anna, book 978-0201633610
book-service    | LRA 0_ffff0a: borrowed 978-0201633610
member-service  | LRA 0_ffff0a: member anna has [978-0134685991, 978-0132350884] -> LIMIT_REACHED
loan-service    | LRA 0_ffff0a: step 2 (member) failed (409) -> CANCEL
book-service    | LRA 0_ffff0a: COMPENSATE -> 978-0201633610 is free again
member-service  | LRA 0_ffff0a: COMPENSATE -> nothing to undo
```

## Answers

- See `../../ex1_lra_saga/solution/README.md` (same protocol, same coordinator).
- A crash between "step done" and "joined" leaves a change that nobody can compensate: the coordinator does not know
  the participant. Joining first means the worst case is a compensation call with "nothing to undo" – harmless, because
  compensations are idempotent.
- The coordinator runs in its own container and calls the URL **it** was given. `localhost` there is the coordinator
  itself. The URL must be reachable from the coordinator (Docker service name and container port).


