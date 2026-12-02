package com.example.library.client;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.ws.rs.core.GenericType;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.rest.client.inject.RestClient;

import java.util.List;
import java.util.Objects;

/**
 * Reads the book list from GET /books_etag and keeps a local copy with its ETag.
 *
 *   200          -> store the new list and its ETag ("fresh")
 *   304 + same ETag as our copy  -> use the local copy ("cache")
 *   304 but no copy, or another ETag -> our copy is missing or old: load GET /books ("reload")
 *
 * The last case matters: the demo server sends 304 at random, even when the list has changed.
 * A correct client never trusts a 304 blindly; it compares the ETag.
 */
@ApplicationScoped
public class CachingBookClient {

    /** Where the answer came from. */
    public enum Source { FRESH, CACHE, RELOAD }

    public record Result(List<Book> books, Source source, int httpStatus, String etag) {
    }

    private static final GenericType<List<Book>> BOOK_LIST = new GenericType<>() { };

    @RestClient
    LibraryApi api;

    private List<Book> cachedBooks;
    private String cachedEtag;

    public synchronized Result books() {
        try (Response response = cachedEtag == null
                ? api.listBooksWithEtag()
                : api.listBooksWithEtag(cachedEtag)) {

            int status = response.getStatus();
            String etag = response.getHeaderString(HttpHeaders.ETAG);

            if (status == Response.Status.OK.getStatusCode()) {
                cachedBooks = response.readEntity(BOOK_LIST);
                cachedEtag = etag;
                return new Result(cachedBooks, Source.FRESH, status, etag);
            }

            if (status == Response.Status.NOT_MODIFIED.getStatusCode()) {
                if (cachedBooks != null && Objects.equals(etag, cachedEtag)) {
                    return new Result(cachedBooks, Source.CACHE, status, etag);
                }
                // 304, but we have no copy or an old one -> load the full list.
                cachedBooks = api.listBooks();
                cachedEtag = etag;
                return new Result(cachedBooks, Source.RELOAD, status, etag);
            }

            throw new IllegalStateException("Unexpected HTTP status " + status + " from GET /books_etag");
        }
    }
}
