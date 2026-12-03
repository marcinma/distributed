# Solution – 03_Sharding / ex1 (C#) – two partitions, two instances


## Run

See the test in `../README.md`. `borrow-all` (shape; which instance gets which partition can differ):

```
== borrow 978-0132350884
BORROWED: [library-2, partition 1] Borrowed Clean Code
== borrow 978-0201633610
BORROWED: [library-1, partition 0] Borrowed Design Patterns
...
```

The partition table in `../README.md` was computed with a Python port of Kafka's murmur2 (it matches the Java table).

## Answers

- See `../../ex1_two_partitions/solution/README.md`.
- With CRC32 some ISBNs land on the other partition (the table above no longer holds). A Java client and a C# client
  would send the same book to different partitions – two instances with two different states for one book, so it
  can be borrowed twice.
- Each consumer group assigns its partitions on its own. The return group can give partition 0 to library-2 while
  the borrow group gives it to library-1: a return would reach the instance without the borrow. All operations on
  one shard need the same owner – one consumer for both topics, or one topic `book-commands` with an `action` field.
- The two stores are different: REST uses PostgreSQL, the Kafka shard uses memory. In a real service one book has one
  owner of its state – here they are separated only to show sharding.

