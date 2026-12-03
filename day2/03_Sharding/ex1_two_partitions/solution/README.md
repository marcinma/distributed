# Solution – 03_Sharding / ex1 (two partitions, two instances)


## Run

```bash
docker compose up -d
docker compose run --rm groups
docker compose run --rm borrow-all
docker compose down
```

`borrow-all` (which instance gets which partition is decided at start-up):

```
BORROWED: Borrowed Clean Code [library-2, partition 1]
BORROWED: Borrowed Design Patterns [library-1, partition 0]
BORROWED: Borrowed Effective Java [library-1, partition 0]
BORROWED: Borrowed Spring in Action [library-1, partition 0]
BORROWED: Borrowed Head First Design Patterns [library-2, partition 1]
```

## Answers

- The key `978-0134685991` always hashes to partition 0, and partition 0 is assigned to one instance.
- Partition 1 moves to library-1 (rebalance). The *messages* move, the *state* does not: library-1 has its
  own `BookStore`, where Clean Code was never borrowed. The shard's state was lost with library-2.
- Without a key the producer spreads records over the partitions (sticky / round robin). Requests for one book
  land on different instances, each with its own state – the same book can be borrowed twice.
- `library-3` gets no partition and stays idle. With 3 partitions `murmur2 % 3` changes for most keys:
  books move to other partitions and other instances (with the state problem above). Choose the number of
  partitions up front; increasing it re-shards the keys.


