package com.example.library.client;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.rest.client.inject.RegisterRestClient;

import java.util.List;

/**
 * Typed REST client for the library server. Quarkus generates the implementation.
 * Base URL: quarkus.rest-client.library.url (application.properties or env QUARKUS_REST_CLIENT_LIBRARY_URL).
 *
 * Methods that return Response give access to the status code and the headers (needed for ETag / 304).
 */
@RegisterRestClient(configKey = "library")
@Path("/")
@Produces(MediaType.APPLICATION_JSON)
public interface LibraryApi {

    /** GET /books – always 200 with the full list. */
    @GET
    @Path("books")
    List<Book> listBooks();

    /** GET /books_etag without If-None-Match (first call, nothing cached yet). */
    @GET
    @Path("books_etag")
    Response listBooksWithEtag();

    /** GET /books_etag with If-None-Match: the ETag of the copy we already have. */
    @GET
    @Path("books_etag")
    Response listBooksWithEtag(@HeaderParam(HttpHeaders.IF_NONE_MATCH) String ifNoneMatch);

    /** PUT /books/{isbn}/borrow – 200, 404 or 409. */
    @PUT
    @Path("books/{isbn}/borrow")
    Response borrow(@PathParam("isbn") String isbn);
}
