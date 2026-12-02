# 02_Avro / ex2 – Writer schema vs. reader schema

**Goal:** change the Avro `Book` schema and find out which changes old and new services survive.
Same question as 01_ProtoBuff/ex2, but Avro solves it in a different way.


## How Avro evolution works

Avro bytes contain **only the values**, in schema order. To read them you need two schemas:

- **writer schema** – the schema the data was written with,
- **reader schema** – the schema your code wants.

Avro matches fields **by name** (or by an `aliases` entry of the reader field):

| Situation | Result |
|-----------|--------|
| Field in writer and reader | value is copied |
| Field only in writer | value is skipped |
| Field only in reader, **with** `default` | default is used |
| Field only in reader, **no** `default` | error – cannot read |
| Reader field renamed, old name in `aliases` | value is copied |

## Small example

```json
// writer (old)                                  // reader (new)
{ "type": "record", "name": "Member",            { "type": "record", "name": "Member",
  "fields": [                                      "fields": [
    { "name": "memberId", "type": "string" },        { "name": "memberId2", "type": "string","aliases": ["memberId"] },
    { "name": "phone",    "type": "string" }         { "name": "email", "type": "string", "default": "" }
  ] }                                              ] }
```

```java
var reader = new GenericDatumReader<GenericRecord>(writerSchema, readerSchema);
GenericRecord m = reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));
// m = {"memberId": "M-1", "email": ""}   phone skipped, email = default

SchemaCompatibility.checkReaderWriterCompatibility(readerSchema, writerSchema).getType();  // COMPATIBLE

SchemaPairCompatibility check = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
System.out.println("compatibility: " + check.getType());
for (Incompatibility i : check.getResult().getIncompatibilities()) {
    System.out.println("  - " + i.getType() + " at " + i.getLocation() + ": " + i.getMessage());
}
```

## Task


Put the schemas in `src/main/resources`.

1. `book-v1.avsc`: `isbn`, `title`, `isBorrowed` .
2. `book-v2.avsc`:
   - rename `title` to `name` (keep the old name in `aliases`),
   - add `author` (string, default `"unknown"`), give `isBorrowed` a default `false`,
   - add `tags` (array of string, default `[]`).
3. `book-v2-bad.avsc`: like v1, plus `author` **without** a default.
4. Write `com.example.library.AvroEvolutionDemo`:
   - encode one v1 record and one v2 record with `GenericDatumWriter` + `BinaryEncoder`,
   - for the three pairs below, print `SchemaCompatibility.checkReaderWriterCompatibility(reader, writer)`
     and then try to decode the bytes with `new GenericDatumReader<>(writer, reader)`:
     1. v1 data → v2 reader
     2. v2 data → v1 reader
     3. v1 data → v2-bad reader

### Questions

- Which case fails, and why does case 1 work although `title` was renamed?
- What is the smallest change to `book-v1.avsc` that would make case 2 work?
  Is that a realistic fix for a service already running in production?
- Protobuf matches fields by **number**, Avro by **name**. What does a rename mean in each format?

### Hint

Load each schema with a **new** `Schema.Parser()`: all three files define the same full name
`com.example.library.avro.Book`, and one parser does not accept the same name twice.

## Build and run

```bash
docker run --rm -v "$PWD":/app -v library-m2:/root/.m2 -w /app \
  maven:3-eclipse-temurin-25-noble mvn -B package

docker run --rm -v "$PWD":/app -w /app maven:3-eclipse-temurin-25-noble \
  java -cp "target/library-avro-evolution-1.0.jar:target/lib/*" com.example.library.AvroEvolutionDemo
```


