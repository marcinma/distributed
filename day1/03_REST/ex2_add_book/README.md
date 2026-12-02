# 03_REST / ex2 – `POST /books` with validation

**Goal:** let clients add new books.  `201 Created` + `Location`, request validation with
Bean Validation (`400`), and duplicate detection (`409`). 
Start from your ex1 result or from `../ex1_return_book/solution`.

## Small example

```java
public record NewMember(
        @NotBlank String memberId,
        @Email @NotBlank String email) {
}

@POST
@Path("members")
@Consumes(MediaType.APPLICATION_JSON)
public Response addMember(@Valid @NotNull NewMember m, @Context UriInfo uriInfo) {
    Member created = members.add(m.memberId(), m.email());
    URI location = uriInfo.getBaseUriBuilder().path("members").path(created.memberId()).build();
    return Response.created(location).entity(created).build();       // 201 + Location header
}
```

With the dependency `io.quarkus:quarkus-hibernate-validator`, Quarkus checks `@Valid` parameters
**before** the method runs. A violation returns `400 Bad Request` with a JSON list of the wrong fields.

## Task

1. `quarkus-hibernate-validator` in `pom.xml` (no version, the Quarkus BOM manages it).
2. Create the record `NewBook(isbn, title)`:
   - `isbn`: required, format `\d{3}-\d{10}` (like `978-0135957059`)
   - `title`: required, at most 200 characters
3. In `BookStore` add:
   - `Optional<Book> find(String isbn)`
   - `Book addBook(String isbn, String title)` – new books are not borrowed. Use
     `putIfAbsent` so that two parallel calls cannot both add the same ISBN.
     Duplicate → new `BookAlreadyExistsException`.
4. In `LibraryResource` add:
   - `GET /books/{isbn}` → `200` + book, `404`
   - `POST /books` → `201 Created` + `Location: .../books/{isbn}` + book, `400` invalid body, `409` duplicate

### Test

```bash

# 201 + Location header
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"978-0135957059","title":"The Pragmatic Programmer"}'

# Follow the Location
curl -s -i http://localhost:8080/books/978-0135957059

# Same again -> 409
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"978-0135957059","title":"The Pragmatic Programmer"}'

# Invalid -> 400 with the list of violations
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"12345","title":""}'

```

On Windows PowerShell use `curl.exe` and put the JSON in a file: `-d '@book.json'`.
Or use Swagger UI: http://localhost:8080/q/swagger-ui

### Questions

- Why does `POST /books` return `201` and not `200`? What is the `Location` header good for?
- `POST` is not idempotent. The client gets a timeout and sends the same `POST` again. What happens
  here, and why is it harmless in this API? (Hint: who chooses the ISBN?)
- Restart the server (`docker compose restart library-server`). Where is your new book?
  (This is the problem that 04_Resilience/ex1 solves.)


