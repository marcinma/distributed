# 01_ProtoBuff / ex2 – Schema evolution

**Goal:** change the `Book` message without breaking services that still use the old version.
In a distributed system you can never update all services at the same time, so old and new
versions of a message must work together.


## Rules (proto3)

| Change | Safe? |
|--------|-------|
| Add a field with a **new** number | yes – old readers keep it as an *unknown field* |
| Remove a field and mark its number and name `reserved` | yes |
| Rename a field (same number, same type) | yes for binary, **no** for JSON (field name is in the JSON) |
| Change the type of an existing number (e.g. `bool` → `string`) | **no** – data is read wrongly or parsing fails |
| Reuse the number of a removed field | **no** – old clients still send the old value with that number |

A field that is not in the bytes gets its default value: `""`, `0`, `false`, empty list, enum value `0`.

## Small example

```proto
// v1
message Member {
  string member_id = 1;
  string phone = 2;
}

// v2: phone removed, e-mail added
message Member {
  reserved 2;
  reserved "phone";
  string member_id = 1;
  string email = 3;        // new number, never 2
}
```

```java
var v1 = MemberV1.parseFrom(v2Bytes);
v1.getUnknownFields().asMap().keySet();   // [3] -> e-mail is kept, not lost
```

## Task

Create a Maven project like ex1 

1. `src/main/proto/book_v1.proto`, package `library.v1`, Java package `com.example.library.v1`:
   the `Book` from previous exercise
2. `src/main/proto/book_v2.proto`, package `library.v2`, Java package `com.example.library.v2`:
   - remove `is_borrowed` and reserve its number and name,
   - add `author`, a list `tags`, and an enum `state` (`BOOK_STATE_UNSPECIFIED`, `AVAILABLE`, `BORROWED`, `LOST`).
   Give the two files different `java_outer_classname` values.
3. Write `com.example.library.EvolutionDemo` with three cases:
   1. **new writer → old reader:** serialize a full v2 book, parse it as v1. Print the fields and
      `getUnknownFields()`.
   2. **old writer → new reader:** serialize a v1 book with `is_borrowed = true`, parse it as v2.
      What is `state`? Where is the old `is_borrowed` value?
   3. **round trip:** v2 bytes → parse as v1 → change the title with `toBuilder()` → serialize →
      parse as v2. Is `author` still there?

### Questions

- In case 2 the new service gets `state = BOOK_STATE_UNSPECIFIED`. How should the new service handle it?
- Why must you write `reserved 3;` and not just delete the line?

### Hint

Both files generate a class named `Book`. In Java use the full names:
`com.example.library.v1.Book` and `com.example.library.v2.Book`.

## Build and run

```bash
docker run --rm -v "$PWD":/app -v library-m2:/root/.m2 -w /app \
  maven:3-eclipse-temurin-25-noble mvn -B package

docker run --rm -v "$PWD":/app -w /app maven:3-eclipse-temurin-25-noble \
  java -cp "target/library-proto-evolution-1.0.jar:target/lib/*" com.example.library.EvolutionDemo
```


