# Solution – 02_Pekko / ex1 (C#) – Akka.NET library with return



## Run

See the test in `../README.md`. Log (shape):

```
library-1  | BorrowProcessor: borrow-requests: cluster member Up on akka.tcp://library@library-1:4053 - start reading
library-2  | BookActor 978-0134685991 started on akka.tcp://library@library-2:4053
library-2  | BookActor 978-0134685991: borrow request 7c1e… -> BORROWED
```

## Answers

- See `../../ex1_return_book/solution/README.md`.
- Replay looks for the type by its stored manifest (assembly-qualified .NET type name with the default JSON
  serializer). A moved or renamed type is not found: replay fails and the actor does not start. Keep event types
  stable, or register a serializer with your own manifests (and an "event adapter" for old names).
- One owner per piece of state: either the actor (and REST asks the actor too) or the table. Two independent states
  for one book can disagree – here they are separate only to show both techniques.


