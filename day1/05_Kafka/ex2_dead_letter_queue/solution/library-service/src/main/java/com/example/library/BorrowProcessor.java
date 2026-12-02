package com.example.library;

import com.example.library.BorrowResult.Status;
import io.quarkus.logging.Log;
import io.smallrye.reactive.messaging.kafka.Record;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Outgoing;

/**
 * Kafka version of "PUT /books/{isbn}/borrow".
 *
 *   topic borrow-requests  --(BorrowRequest)-->  borrow()  --(BorrowResult)-->  topic borrow-results
 *
 * Quarkus Messaging reads each request, calls this method, and writes the returned record.
 * The incoming offset is committed only after the result was written (at-least-once).
 *
 * Exercise 05/ex2: an invalid request (no requestId or no isbn) throws InvalidRequestException.
 * The message is then "nacked" and goes to the dead letter topic borrow-requests-dlq
 * (failure-strategy=dead-letter-queue in application.properties). The channel keeps running.
 */
@ApplicationScoped
public class BorrowProcessor {

    @Inject
    BookStore store;

    @Incoming("borrow-requests")
    @Outgoing("borrow-results")
    public Record<String, BorrowResult> borrow(BorrowRequest request) {
        // Poison message? -> exception -> dead letter queue. No answer is sent: without a valid
        // requestId the client could not match it anyway.
        RequestValidator.check(request == null ? null : request.requestId(),
                request == null ? null : request.isbn());

        Log.infof("Request %s: borrow %s", request.requestId(), request.isbn());

        BorrowResult result;
        try {
            Book book = store.borrow(request.isbn());
            result = new BorrowResult(request.requestId(), request.isbn(), Status.BORROWED,
                    "Borrowed " + book.title(), book);
        } catch (BookStore.BookNotFoundException e) {
            result = new BorrowResult(request.requestId(), request.isbn(), Status.NOT_FOUND, e.getMessage(), null);
        } catch (BookStore.BookAlreadyBorrowedException e) {
            result = new BorrowResult(request.requestId(), request.isbn(), Status.ALREADY_BORROWED, e.getMessage(), null);
        }

        Log.infof("Result  %s: %s - %s", result.requestId(), result.status(), result.message());
        // Kafka key = ISBN (same partition as the request), value = JSON of BorrowResult
        return Record.of(request.isbn(), result);
    }
}
