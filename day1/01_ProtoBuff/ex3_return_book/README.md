# 01_ProtoBuff / ex3 – New gRPC call `ReturnBook`

**Goal:** extend with gRPC contract to borrow book

## gRPC proto


```proto
// Borrow action: which book to borrow.
message BorrowRequest {
  string isbn = 1;
}

message ListBooksRequest {}

message ListBooksResponse {
  repeated Book books = 1;
}

service LibraryService {
  // Returns all books with their current borrow state.
  rpc ListBooks (ListBooksRequest) returns (ListBooksResponse);

  // Borrows a book. Returns the updated book.
  // Errors: NOT_FOUND (unknown ISBN), FAILED_PRECONDITION (already borrowed).
  rpc BorrowBook (BorrowRequest) returns (Book);
}
```

```java
Server server = NettyServerBuilder.forPort(port)
                .addService(new LibraryServiceImpl(store))   // library.LibraryService       (protobuf)
                .addService(new LibraryAvroService(store))   // library.LibraryServiceAvro   (Avro)
                .build()
                .start();

if (current.borrowed() || !books.replace(isbn, current, borrowed)) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Book " + isbn + " (" + current.title() + ") is already borrowed")
                    .asRuntimeException();
        }


@Override
public void listBooks(ListBooksRequest request, StreamObserver<ListBooksResponse> responseObserver) {
    ListBooksResponse response = ListBooksResponse.newBuilder()
            .addAllBooks(store.list().stream().map(LibraryServiceImpl::toProto).toList())
            .build();
    responseObserver.onNext(response);
    responseObserver.onCompleted();
}
}
```

## Task

1. Write gRPC server that handles listing and borrowing books
2. Write client that will also use protobuf for borrowing books

### Test

```bash
docker compose up -d
docker compose run --rm client-return                     # FAILED_PRECONDITION – not borrowed yet
docker compose run --rm client                            # borrow 978-0134685991
docker compose run --rm client-return                     # OK: returned "Effective Java"
docker compose run --rm client                            # borrow works again
docker compose run --rm client-return library-server 50051 123   # NOT_FOUND
docker compose down
```

### Questions

- Why do you need the atomic `replace(isbn, current, returned)` and not just `put(...)`?
  (Think of two clients returning the same book at the same time.)


