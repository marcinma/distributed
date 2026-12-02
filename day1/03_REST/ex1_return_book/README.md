# 03_REST / ex1 – `PUT /books/{isbn}/return`

**Goal:** add the "return a book" operation to the REST library. It is the REST version of the gRPC call
`ReturnBook` from 01_ProtoBuff/ex3. The REST service grows step by step in this folder and becomes the
base for 04_Resilience (PostgreSQL).


## Start with

```properties
quarkus.http.host=0.0.0.0
quarkus.http.port=8080

# Swagger UI is only in dev mode by default. Include it in the packaged app too.
quarkus.swagger-ui.always-include=true
quarkus.swagger-ui.path=/q/swagger-ui

quarkus.smallrye-openapi.info-title=Library REST API
quarkus.smallrye-openapi.info-version=1.0
quarkus.smallrye-openapi.info-description=Same library as the gRPC example: list books and borrow a book by ISBN.

```


- `BookStore` with exceptions `BookNotFoundException` and `BookAlreadyBorrowedException`
- `LibraryResource.error(status, message)` → JSON body `{"error":"..."}`


A JAX-RS (Jakarta REST) method that maps business errors to HTTP status codes:

```java
import jakarta.ws.rs.core.EntityTag;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

/** In-memory "dictionary": ISBN -> book. */
private final Map<String, Book> books = new ConcurrentHashMap<>();

@GET
@Path("books")
@Operation(summary = "List all books", description = "Returns all books with their current borrow state.")
@APIResponse(responseCode = "200", description = "All books",
        content = @Content(schema = @Schema(type = SchemaType.ARRAY, implementation = Book.class)))
public List<Book> listBooks() {
    return store.list();
}

@PUT
@Path("books/{isbn}/renew")
public Response renewBook(@PathParam("isbn") String isbn) {
    try {
        return Response.ok(store.renew(isbn)).build();                 // 200 + JSON body
    } catch (BookStore.BookNotFoundException e) {
        return error(Response.Status.NOT_FOUND, e.getMessage());      // 404
    } catch (BookStore.BookNotBorrowedException e) {
        return error(Response.Status.CONFLICT, e.getMessage());       // 409
    }
}
```

Why `PUT` and not `POST`? `PUT` is *idempotent*: sending the same request twice leaves the server in the
same state (the book is returned). The second call answers `409`, but the state does not change.

## Task

1. In `BookStore` add `BookNotBorrowedException` and `returnBook(String isbn)`:
   - unknown ISBN → `BookNotFoundException`
   - not borrowed → `BookNotBorrowedException("Book <isbn> (<title>) is not borrowed")`
   - otherwise set `borrowed = false` with the atomic `books.replace(isbn, current, returned)`
3. In `LibraryResource` add `PUT /books/{isbn}/return`: `200` + book, `404`, `409`.
   Add OpenAPI annotations like on `borrowBook`, so it shows in Swagger UI.
4. Optional: add a curl service `client-return` to `docker-compose.yml`.

### Test

```bash
docker compose up -d
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/return   # 409 – not borrowed
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/borrow   # 200
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/return   # 200, "borrowed":false
curl -s -i -X PUT http://localhost:8080/books/123/return              # 404
docker compose down
```

On Windows PowerShell use `curl.exe`. Check the new operation in Swagger UI: http://localhost:8080/q/swagger-ui

### Questions

- Compare with gRPC: which HTTP status matches `FAILED_PRECONDITION`? Why is it not `400`?
- Is `PUT /books/{isbn}/return` really idempotent? What does the client see on the second call?
- Another design is `PATCH /books/{isbn}` with body `{"borrowed": false}`. What is better or worse?


