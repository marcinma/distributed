package com.example.library;

import jakarta.inject.Inject;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.EntityTag;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import io.smallrye.faulttolerance.api.CircuitBreakerMaintenance;
import io.smallrye.faulttolerance.api.CircuitBreakerName;
import org.eclipse.microprofile.faulttolerance.CircuitBreaker;
import org.eclipse.microprofile.faulttolerance.Fallback;
import org.eclipse.microprofile.faulttolerance.Retry;
import org.eclipse.microprofile.faulttolerance.Timeout;
import org.eclipse.microprofile.faulttolerance.exceptions.CircuitBreakerOpenException;
import org.eclipse.microprofile.openapi.annotations.Operation;
import org.eclipse.microprofile.openapi.annotations.enums.SchemaType;
import org.eclipse.microprofile.openapi.annotations.headers.Header;
import org.eclipse.microprofile.openapi.annotations.media.Content;
import org.eclipse.microprofile.openapi.annotations.media.Schema;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponse;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponses;
import org.eclipse.microprofile.openapi.annotations.tags.Tag;

import java.net.URI;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

/**
 * REST version of the gRPC LibraryService.
 *
 *   GET /books               -> ListBooks
 *   PUT /books/{isbn}/borrow -> BorrowBook (404 unknown ISBN, 409 already borrowed)
 *   PUT /books/{isbn}/return -> ReturnBook (404 unknown ISBN, 409 not borrowed)   [exercise 03/ex1]
 *   GET /books/{isbn}        -> one book (404 unknown ISBN)                          [exercise 03/ex2]
 *   POST /books              -> add a book (201 + Location, 400 invalid, 409 exists) [exercise 03/ex2]
 *   GET /books_etag          -> ListBooks with an ETag header; randomly returns 304 Not Modified
 *   GET /books_circuit       -> ListBooks behind a circuit breaker with a fallback
 *                               (?fail=true always fails, ?fail=false never fails, no parameter: fails randomly ~50%)
 *
 * Exercise 04/ex3 – the database can be slow or down:
 *   GET  /books              -> @Timeout + @Retry + @CircuitBreaker, fallback = last list read from the DB
 *   POST, PUT borrow/return  -> @Timeout + @Retry + @CircuitBreaker, fallback = 503 + Retry-After
 * Business answers (404, 409) are normal responses, not exceptions, so they never count as failures.
 */
@Path("/")
@Produces(MediaType.APPLICATION_JSON)
@Tag(name = "Library")
public class LibraryResource {

    /** JSON error body, e.g. {"error":"No book with ISBN 123"}. */
    public record ErrorMessage(String error) {
    }

    /** Name of the circuit breaker, used to read its state (CLOSED / OPEN / HALF_OPEN). */
    static final String BOOKS_CIRCUIT = "books-circuit";

    /** Circuit breaker of GET /books (database reads). */
    static final String DB_READ_CIRCUIT = "db-read";

    /** Seconds a client should wait before it tries again when the database is down. */
    static final String RETRY_AFTER_SECONDS = "10";

    @Inject
    BookStore store;

    @Inject
    CircuitBreakerMaintenance circuitBreakers;

    /** Last successful result of /books_circuit. The fallback returns this copy. */
    private final AtomicReference<List<Book>> lastGoodBooks = new AtomicReference<>(List.of());

    /** Last list read from the database by GET /books. Used by its fallback; null = nothing read yet. */
    private final AtomicReference<List<Book>> lastBooksFromDb = new AtomicReference<>();

    @GET
    @Path("books")
    @Operation(summary = "List all books", description = "Returns all books with their current borrow state.")
    @APIResponses({
        @APIResponse(responseCode = "200", description = "All books (header X-Fallback: true = cached copy, database not reachable)",
                content = @Content(schema = @Schema(type = SchemaType.ARRAY, implementation = Book.class))),
        @APIResponse(responseCode = "503", description = "Database not reachable and no cached copy yet",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class)))
    })
    @Timeout(value = 2, unit = ChronoUnit.SECONDS)
    @Retry(maxRetries = 2, delay = 300, delayUnit = ChronoUnit.MILLIS,
            abortOn = CircuitBreakerOpenException.class)
    @CircuitBreaker(requestVolumeThreshold = 4, failureRatio = 0.5,
            delay = 10, delayUnit = ChronoUnit.SECONDS, successThreshold = 2)
    @CircuitBreakerName(DB_READ_CIRCUIT)
    @Fallback(fallbackMethod = "listBooksFallback")
    public Response listBooks() {
        List<Book> books = store.list();
        lastBooksFromDb.set(books);
        return Response.ok(books)
                .header("X-Fallback", false)
                .build();
    }

    /** Database not reachable (or circuit OPEN): answer from the last copy, or 503 if there is none. */
    public Response listBooksFallback() {
        List<Book> cached = lastBooksFromDb.get();
        if (cached == null) {
            return unavailable();
        }
        return Response.ok(cached)
                .header("X-Fallback", true)
                .header("X-Circuit-State", circuitBreakers.currentState(DB_READ_CIRCUIT))
                .build();
    }

    @GET
    @Path("books/{isbn}")
    @Operation(summary = "Get one book")
    @APIResponses({
        @APIResponse(responseCode = "200", description = "The book",
                content = @Content(schema = @Schema(implementation = Book.class))),
        @APIResponse(responseCode = "404", description = "Unknown ISBN",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class)))
    })
    public Response getBook(@PathParam("isbn") String isbn) {
        return store.find(isbn)
                .map(book -> Response.ok(book).build())
                .orElseGet(() -> error(Response.Status.NOT_FOUND, "No book with ISBN " + isbn));
    }

    @POST
    @Path("books")
    @Consumes(MediaType.APPLICATION_JSON)
    @Operation(summary = "Add a book",
            description = "Adds a new, not borrowed book. The Location header points to GET /books/{isbn}.")
    @APIResponses({
        @APIResponse(responseCode = "201", description = "Book added",
                headers = @Header(name = "Location", description = "URL of the new book"),
                content = @Content(schema = @Schema(implementation = Book.class))),
        @APIResponse(responseCode = "400", description = "Invalid body (missing or wrong isbn / title)"),
        @APIResponse(responseCode = "409", description = "A book with this ISBN exists already",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class))),
        @APIResponse(responseCode = "503", description = "Database not reachable, try again later (Retry-After)",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class)))
    })
    // An invalid body (Bean Validation, ConstraintViolationException) is a client error -> HTTP 400.
    // It must not be retried, must not open the circuit and must not become a 503 from the fallback.
    @Timeout(value = 3, unit = ChronoUnit.SECONDS)
    @Retry(maxRetries = 2, delay = 300, delayUnit = ChronoUnit.MILLIS,
            abortOn = {CircuitBreakerOpenException.class, ConstraintViolationException.class})
    @CircuitBreaker(requestVolumeThreshold = 4, failureRatio = 0.5,
            delay = 10, delayUnit = ChronoUnit.SECONDS, successThreshold = 2,
            skipOn = ConstraintViolationException.class)
    @Fallback(fallbackMethod = "addBookFallback", skipOn = ConstraintViolationException.class)
    public Response addBook(@Valid @NotNull NewBook newBook, @Context UriInfo uriInfo) {
        try {
            Book created = store.addBook(newBook.isbn(), newBook.title());
            URI location = uriInfo.getBaseUriBuilder().path("books").path(created.isbn()).build();
            return Response.created(location).entity(created).build();
        } catch (BookStore.BookAlreadyExistsException e) {
            return error(Response.Status.CONFLICT, e.getMessage());
        }
    }



    @PUT
    @Path("books/{isbn}/borrow")
    @Operation(summary = "Borrow a book", description = "Borrows the book with the given ISBN and returns the updated book.")
    @APIResponses({
        @APIResponse(responseCode = "200", description = "Book borrowed",
                content = @Content(schema = @Schema(implementation = Book.class))),
        @APIResponse(responseCode = "404", description = "Unknown ISBN",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class))),
        @APIResponse(responseCode = "409", description = "Book is already borrowed",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class))),
        @APIResponse(responseCode = "503", description = "Database not reachable, try again later (Retry-After)",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class)))
    })
    @Timeout(value = 3, unit = ChronoUnit.SECONDS)
    @Retry(maxRetries = 2, delay = 300, delayUnit = ChronoUnit.MILLIS,
            abortOn = CircuitBreakerOpenException.class)
    @CircuitBreaker(requestVolumeThreshold = 4, failureRatio = 0.5,
            delay = 10, delayUnit = ChronoUnit.SECONDS, successThreshold = 2)
    @Fallback(fallbackMethod = "writeFallback")
    public Response borrowBook(@PathParam("isbn") String isbn) {
        try {
            return Response.ok(store.borrow(isbn)).build();
        } catch (BookStore.BookNotFoundException e) {
            return error(Response.Status.NOT_FOUND, e.getMessage());
        } catch (BookStore.BookAlreadyBorrowedException e) {
            return error(Response.Status.CONFLICT, e.getMessage());
        }
    }

    @PUT
    @Path("books/{isbn}/return")
    @Operation(summary = "Return a book", description = "Returns the borrowed book with the given ISBN and returns the updated book.")
    @APIResponses({
        @APIResponse(responseCode = "200", description = "Book returned",
                content = @Content(schema = @Schema(implementation = Book.class))),
        @APIResponse(responseCode = "404", description = "Unknown ISBN",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class))),
        @APIResponse(responseCode = "409", description = "Book is not borrowed",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class))),
        @APIResponse(responseCode = "503", description = "Database not reachable, try again later (Retry-After)",
                content = @Content(schema = @Schema(implementation = ErrorMessage.class)))
    })
    @Timeout(value = 3, unit = ChronoUnit.SECONDS)
    @Retry(maxRetries = 2, delay = 300, delayUnit = ChronoUnit.MILLIS,
            abortOn = CircuitBreakerOpenException.class)
    @CircuitBreaker(requestVolumeThreshold = 4, failureRatio = 0.5,
            delay = 10, delayUnit = ChronoUnit.SECONDS, successThreshold = 2)
    @Fallback(fallbackMethod = "writeFallback")
    public Response returnBook(@PathParam("isbn") String isbn) {
        try {
            return Response.ok(store.returnBook(isbn)).build();
        } catch (BookStore.BookNotFoundException e) {
            return error(Response.Status.NOT_FOUND, e.getMessage());
        } catch (BookStore.BookNotBorrowedException e) {
            return error(Response.Status.CONFLICT, e.getMessage());
        }
    }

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

    @GET
    @Path("books_circuit")
    @Operation(summary = "List all books behind a circuit breaker",
            description = "Same list as GET /books. ?fail=true always throws a simulated error, "
                    + "?fail=false never fails, without the parameter about 50% of the calls fail. "
                    + "The circuit opens when at least 2 of the last 3 calls failed, stays open for 5 seconds, "
                    + "then 2 successful trial calls close it again. "
                    + "On an error or while the circuit is open, the fallback returns the last successful list "
                    + "with header X-Fallback: true.")
    @APIResponses({
        @APIResponse(responseCode = "200", description = "Books (from the store, or the last good copy from the fallback)",
                headers = {
                    @Header(name = "X-Circuit-State", description = "CLOSED, OPEN or HALF_OPEN"),
                    @Header(name = "X-Fallback", description = "true when the response comes from the fallback")
                },
                content = @Content(schema = @Schema(type = SchemaType.ARRAY, implementation = Book.class)))
    })
    @CircuitBreaker(
            requestVolumeThreshold = 3,
            failureRatio = .66,
            delay = 5,
            delayUnit = ChronoUnit.SECONDS,
            successThreshold = 2
    )
    @CircuitBreakerName(BOOKS_CIRCUIT)
    @Fallback(fallbackMethod = "listBooksCircuitFallback")
    public Response listBooksCircuit(@QueryParam("fail") Boolean fail) {
        // fail == null -> random failure (about 50%), like an unstable downstream dependency
        boolean shouldFail = fail != null ? fail : ThreadLocalRandom.current().nextBoolean();
        if (shouldFail) {
            // Simulated failure. Counts as a failure for the circuit breaker.
            throw new IllegalStateException("Simulated failure (fail=" + fail + ")");
        }
        List<Book> books = store.list();
        lastGoodBooks.set(books);
        return Response.ok(books)
                .header("X-Circuit-State", circuitBreakers.currentState(BOOKS_CIRCUIT))
                .header("X-Fallback", false)
                .build();
    }

    /**
     * Fallback for /books_circuit. Must have the same parameters and return type.
     * Called when the method throws, and also when the circuit is OPEN (then the method is not called at all).
     */
    public Response listBooksCircuitFallback(Boolean fail) {
        return Response.ok(lastGoodBooks.get())
                .header("X-Circuit-State", circuitBreakers.currentState(BOOKS_CIRCUIT))
                .header("X-Fallback", true)
                .build();
    }

    /** Fallback of POST /books. Must have the same parameters as addBook. */
    public Response addBookFallback(@Valid @NotNull NewBook newBook,@Context UriInfo uriInfo) {
        return unavailable();
    }

    /**
     * Fallback of borrow and return: we do NOT know if the change was written
     * (for example a timeout after the UPDATE). The client should ask again later;
     * the operations are idempotent in effect (a second borrow answers 409, see 03_REST/ex1).
     */
    public Response writeFallback(String isbn) {
        return unavailable();
    }

    /** 503 Service Unavailable + Retry-After: a temporary problem, not a client error. */
    private static Response unavailable() {
        return Response.status(Response.Status.SERVICE_UNAVAILABLE)
                .header("Retry-After", RETRY_AFTER_SECONDS)
                .type(MediaType.APPLICATION_JSON)
                .entity(new ErrorMessage("Database not reachable, try again later"))
                .build();
    }

    private static Response error(Response.Status status, String message) {
        return Response.status(status)
                .type(MediaType.APPLICATION_JSON)
                .entity(new ErrorMessage(message))
                .build();
    }
}
