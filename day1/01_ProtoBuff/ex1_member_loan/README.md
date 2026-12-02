# 01_ProtoBuff / ex1 – Member and Loan messages

**Goal:** design the data model of the library as protobuf messages, write it to bytes and read it back.
These messages are the first piece of the bigger library system


## Book design


```proto
message Book {
  string isbn = 1;
  string title = 2;
  bool is_borrowed = 3;
}
```

Only the **number** (`= 1`, `= 2`, …) goes over the wire, not the field name. That is why protobuf is small.

## Small example

A message with an enum, a time stamp and a list:

```proto
syntax = "proto3";
package library.model;
import "google/protobuf/timestamp.proto";       // well-known type, ships with protoc

option java_multiple_files = true;
option java_package = "com.example.library.model";

enum Genre {
  GENRE_UNSPECIFIED = 0;                         // proto3: first enum value must be 0
  FICTION = 1;
}

message Shelf {
  string shelf_id = 1;
  Genre genre = 2;
  google.protobuf.Timestamp checked_at = 3;
  repeated string isbns = 4;                     // repeated = list
}
```

Java (generated classes are immutable, so you use builders):

```java
Shelf shelf = Shelf.newBuilder()
        .setShelfId("A-1")
        .setGenre(Genre.FICTION)
        .addIsbns("978-0134685991")
        .build();

byte[] bytes = shelf.toByteArray();          // serialize
Shelf back   = Shelf.parseFrom(bytes);       // deserialize
String json  = JsonFormat.printer().print(back);   // protobuf-java-util
```

## Task

Create a new Maven project (use `pom.xml` );
you need `protobuf-java` and `protobuf-java-util`, both version `3.25.5`).

1. Write `src/main/proto/library_model.proto` (package `library.model`) with:
   - enum `MemberType`: `MEMBER_TYPE_UNSPECIFIED`, `STUDENT`, `STAFF`
   - message `Member`: `member_id`, `name`, `email`, `type`
   - message `Loan`: `loan_id`, `isbn`, `member_id`, `borrowed_at` and `due_at` (`google.protobuf.Timestamp`)
   - message `MemberLoans`: one `member` and a list of `loans`
2. Write `com.example.library.LoanDemo` (main class) that:
   - builds one `MemberLoans` with 2 loans (due in 14 and 30 days),
   - writes `toByteArray()` to the file `member-loans.bin`,
   - reads the file, parses it, prints the member and the loans, and prints `parsed.equals(original)`,
   - prints the same data as JSON and the size of both formats.
3. Build and run it (see below).

### Expected output (shape)

```
Written 1xx bytes to member-loans.bin
Parsed member: Anna Nowak (STUDENT)
  loan L-1  isbn=978-0134685991  due=2026-12-14T10:00:00Z
  loan L-2  isbn=978-0132350884  due=2026-12-30T10:00:00Z
Same as original: true
Size: protobuf ... bytes, JSON ... bytes (protobuf is ..% of JSON)
```

### Questions

- Why is the protobuf file smaller than the JSON?
- Open `member-loans.bin` in a hex viewer. Can you find the text `Anna Nowak`? Can you find the field names?

### Hints

- `Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano())`
- Generated class names come from the message names; with `java_multiple_files = true`
  each message is its own class in `com.example.library.model`.

## Build and run

With Docker generate target to use classes

```bash
docker run --rm -v "$PWD":/app -v library-m2:/root/.m2 -w /app \
  maven:3-eclipse-temurin-25-noble mvn -B package
```

Now you can use generated classes and finalize task

```bash
docker run --rm -v "$PWD":/app -w /app maven:3-eclipse-temurin-25-noble \
  java -cp "target/library-proto-model-1.0.jar:target/lib/*" com.example.library.LoanDemo
```

On Windows PowerShell replace `"$PWD"` with `${PWD}`.


