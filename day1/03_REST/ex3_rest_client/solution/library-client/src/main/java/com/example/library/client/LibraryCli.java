package com.example.library.client;

import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import jakarta.inject.Inject;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.rest.client.inject.RestClient;

/**
 * Command line:
 *
 *   java -jar library-client/target/quarkus-app/quarkus-run.jar [rounds] [isbn]
 *
 * 1. Reads the book list `rounds` times through the ETag cache and prints where each answer came from.
 * 2. If an ISBN is given: borrows it (the list and its ETag change on the server),
 *    then reads the list `rounds` times again.
 *
 * Exit code: 0 = OK, 1 = the borrow failed (404 / 409).
 */
@QuarkusMain
public class LibraryCli implements QuarkusApplication {

    @Inject
    CachingBookClient books;

    @RestClient
    LibraryApi api;

    @Override
    public int run(String... args) {
        int rounds = args.length > 0 && !args[0].isBlank() ? Integer.parseInt(args[0]) : 5;
        String isbn = args.length > 1 && !args[1].isBlank() ? args[1] : null;

        readList(rounds);

        int exitCode = 0;
        if (isbn != null) {
            System.out.println();
            System.out.println("== PUT /books/" + isbn + "/borrow");
            exitCode = borrow(isbn) ? 0 : 1;
            System.out.println();
            readList(rounds);
        }
        return exitCode;
    }

    private void readList(int rounds) {
        System.out.println("== GET /books_etag x " + rounds);
        for (int i = 1; i <= rounds; i++) {
            CachingBookClient.Result r = books.books();
            long borrowed = r.books().stream().filter(Book::borrowed).count();
            System.out.printf("  %d. HTTP %d  %-6s  ETag %-12s  %d books, %d borrowed%n",
                    i, r.httpStatus(), r.source(), r.etag(), r.books().size(), borrowed);
        }
    }

    private boolean borrow(String isbn) {
        // Status >= 400: the default exception mapper of the REST client throws WebApplicationException.
        try (Response response = api.borrow(isbn)) {
            System.out.println("  HTTP " + response.getStatus() + "  " + response.readEntity(String.class));
            return response.getStatus() == 200;
        } catch (WebApplicationException e) {
            Response response = e.getResponse();
            System.out.println("  HTTP " + response.getStatus() + "  " + response.readEntity(String.class));
            return false;
        }
    }
}
