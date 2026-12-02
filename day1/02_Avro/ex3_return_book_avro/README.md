# 02_Avro / ex3 – `ReturnBook` in the Avro gRPC service

**Goal:** add the call `ReturnBook` to the Avro service `library.LibraryServiceAvro`. For protobuf,
`protoc` generated the service code (01_ProtoBuff/ex3). For Avro there is no gRPC generator, so you
write the method descriptor yourself. After this exercise both services offer the full borrow cycle.



## What you already have

`LibraryAvroService` in `../../gRPC`:

- `AvroMarshaller<T>` – turns Avro objects into bytes and back,
- one `MethodDescriptor` per call (`LIST_BOOKS`, `BORROW_BOOK`) – service name, method name, marshallers,
- `bindService()` – connects each descriptor to a handler method.

## Small example

A new call needs four things: a record, a descriptor, a binding, a handler.

```avdl
record RenewRequest {
  string isbn;
}
```

```java
public static final MethodDescriptor<RenewRequest, Book> RENEW_BOOK =
        MethodDescriptor.<RenewRequest, Book>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE_NAME, "RenewBook"))
                .setRequestMarshaller(new AvroMarshaller<>(RenewRequest.class))
                .setResponseMarshaller(new AvroMarshaller<>(Book.class))
                .build();

// in bindService():
        .addMethod(RENEW_BOOK, ServerCalls.asyncUnaryCall(this::renewBook))

// client:
Book b = ClientCalls.blockingUnaryCall(channel, LibraryAvroService.RENEW_BOOK, options, request);
```

## Task

1. In `src/main/avro/library.avdl` add `record ReturnRequest { string isbn; }`.
2. In `LibraryAvroService` add the descriptor `RETURN_BOOK` (method name `ReturnBook`), bind it in
   `bindService()` and write the handler. Use the shared `BookStore.returnBook(...)`.
3. Write `ReturnClientAvro` (`<host> <port> <isbn>`, exit code 0 / 1) and add the service
   `client-return-avro` to `docker-compose.yml`.

### Test

```bash
docker compose up -d
docker compose run --rm client-avro                       # Avro: borrow 978-0201633610
docker compose run --rm client-return-avro                # Avro: OK: returned "Design Patterns"
docker compose run --rm client                            # protobuf: borrow 978-0134685991
docker compose run --rm client-return-avro library-server 50051 978-0134685991   # Avro returns a book borrowed with protobuf
docker compose run --rm client-return-avro library-server 50051 123               # NOT_FOUND
docker compose down
```

### Questions

- The method name is the string `"ReturnBook"`. What happens if the client and the server use
  different strings (e.g. a typo)? Which gRPC status do you get?
- The protobuf call is `library.LibraryService/ReturnBook`, the Avro call is
  `library.LibraryServiceAvro/ReturnBook`. Why can the protobuf client not call the Avro service?
- What would you need to change if `ReturnRequest` got a second field `memberId` later?
  Think of ex2: do old clients still work?


