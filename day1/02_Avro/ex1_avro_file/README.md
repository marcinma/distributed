# 02_Avro / ex1 – Books in an Avro data file

**Goal:** store the library books in an Avro *data file* and read them back, 


## Protobuf vs. Avro in one sentence

Protobuf puts **field numbers** in the bytes. Avro puts **no field information** in the bytes at all –
the reader must have the writer's schema. A data file solves this: it stores the schema once in the
file header, then all records.



`src/main/avro/Member.avsc`:

```json
{
  "type": "record",
  "namespace": "com.example.library.avro",
  "name": "Member",
  "fields": [
    { "name": "memberId", "type": "string" },
    { "name": "email",    "type": ["null", "string"], "default": null }
  ]
}
```

`["null", "string"]` is a *union*: the field may be `null`. The default must match the first type.

```java
try (var writer = new DataFileWriter<>(new SpecificDatumWriter<>(Member.class))) {
    writer.setCodec(CodecFactory.deflateCodec(6));
    writer.create(Member.getClassSchema(), new File("members.avro"));   // header + schema
    writer.append(Member.newBuilder().setMemberId("M-1").setEmail(null).build());
}

try (var reader = new DataFileReader<>(new File("members.avro"), new GenericDatumReader<GenericRecord>())) {
    System.out.println(reader.getSchema());      // schema read from the file
    for (GenericRecord r : reader) System.out.println(r.get("memberId"));
}
```

## Task



1. Write `src/main/avro/Book.avsc` (namespace `com.example.library.avro`):
   `isbn`, `title`, `isBorrowed` (boolean, default `false`), `author` (optional string, default `null`).
2. Write `com.example.library.BooksFileDemo`:
   - write the 5 library books 
   - read the file with `SpecificDatumReader<Book>` and print ISBN, title, author,
   - read the file again with `GenericDatumReader<GenericRecord>` (no generated class) and print the
     schema stored in the file and the codec (`reader.getMetaString("avro.codec")`).

### Questions

- Open `books.avro` in a text editor. What can you read in the first lines?
- Why can the generic reader work without the class `Book`?

## Build and run

```bash
docker run --rm -v "$PWD":/app -v library-m2:/root/.m2 -w /app \
  maven:3-eclipse-temurin-25-noble mvn -B package

docker run --rm -v "$PWD":/app -w /app maven:3-eclipse-temurin-25-noble \
  java -cp "target/library-avro-file-1.0.jar:target/lib/*" com.example.library.BooksFileDemo
```

## Solution

`solution/` – run it with `docker compose run --rm demo`.
