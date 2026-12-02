# 03_REST / ex3 – Typed REST client with an ETag cache

**Goal:** write the *client side* of the library as a reusable Java component: a typed Quarkus REST
client (`@RegisterRestClient`) 

Uses the server from `../ex2_add_book/solution`.

## Etag

```java
    @GET
    @Path("books_etag")
    @Operation(summary = "List all books with ETag (randomly 304)",
            description = "Same list as GET /books with an ETag header. "
                    + "About 50% of the calls return 304 Not Modified with no body, "
                    + "whether or not the client sends If-None-Match.")
    @APIResponses({
        @APIResponse(responseCode = "200", description = "All books",
                headers = @Header(name = "ETag", description = "Version tag of the book list"),
                content = @Content(schema = @Schema(type = SchemaType.ARRAY, implementation = Book.class))),
        @APIResponse(responseCode = "304", description = "Not Modified (random), no body",
                headers = @Header(name = "ETag", description = "Version tag of the book list"))
    })
    public Response listBooksWithEtag() {
        List<Book> books = store.list();

        // The tag changes when the list changes (for example after a borrow).
        EntityTag etag = new EntityTag(Integer.toHexString(books.hashCode()));

        if (ThreadLocalRandom.current().nextBoolean()) {
            return Response.notModified(etag).build();
        }
        return Response.ok(books).tag(etag).build();
    }
```
## Small example of client

A typed client: you write an interface, Quarkus generates the HTTP code.

```properties

quarkus.rest-client.library.url=http://localhost:8080

# Do not wait forever for the server.
quarkus.rest-client.library.connect-timeout=2000
quarkus.rest-client.library.read-timeout=5000

# Short console output: hide Quarkus banner/startup lines.
quarkus.banner.enabled=false
quarkus.log.level=WARN
quarkus.log.category."com.example".level=INFO
```

```java
@RegisterRestClient(configKey = "library")          // URL: quarkus.rest-client.library.url
@Path("/")
public interface LibraryApi {

    @GET @Path("books")
    List<Book> listBooks();                          // JSON -> List<Book>

    @GET @Path("books_etag")
    Response listBooksWithEtag(@HeaderParam(HttpHeaders.IF_NONE_MATCH) String ifNoneMatch);
}

@Inject @RestClient LibraryApi api;

try (Response r = api.listBooksWithEtag("\"1a2b3c\"")) {
    if (r.getStatus() == 304) { /* use my copy */ }
    String etag = r.getHeaderString(HttpHeaders.ETAG);
    List<Book> books = r.readEntity(new GenericType<List<Book>>() { });
}
```

Return type `Response` gives you the status and headers. A status `>= 400` throws
`WebApplicationException` (default exception mapper of the REST client).

## Task



In `library-client`:

1. `Book` record (copy of the JSON format, no shared code with the server).
2. `LibraryApi` – typed client for `GET /books`, `GET /books_etag` 
3. `application.properties`: `quarkus.rest-client.library.url=http://localhost:8080`, plus connect and
   read timeouts. In Docker set `QUARKUS_REST_CLIENT_LIBRARY_URL=http://library-server:8080`.

### Test

```bash
docker compose up -d
docker compose run --rm client                        # 5 reads: FRESH / CACHE / RELOAD
docker compose run --rm client 5 978-0134685991       # read, borrow (ETag changes), read again
docker compose run --rm client 5 978-0134685991       # borrow again -> HTTP 409, exit code 1
docker compose down
```

### Questions

- After the borrow, the next `304` carries a **new** ETag. What would a naive client (that trusts every
  `304`) show to the user?
- Why must every `Response` be closed (try-with-resources)?



