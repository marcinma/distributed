package com.example.library;

import com.example.library.BorrowResult.Status;
import io.quarkus.logging.Log;
import io.smallrye.reactive.messaging.kafka.Record;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Outgoing;

import java.util.Optional;

/**
 * Kafka version of "PUT /books/{isbn}/borrow".
 *
 *   topic borrow-requests  --(BorrowRequest)-->  borrow()  --(BorrowResult)-->  topic borrow-results
 *
 * The incoming offset is committed only after the result was written (at-least-once).
 *
 * Exercise 01/ex1 – idempotent consumer: a request id that was already handled gets the same answer
 * again (from ProcessedRequests). The book store is not called a second time.
 */
@ApplicationScoped
public class BorrowProcessor {

    @Inject
    BookStore store;

    @Inject
    ProcessedRequests processed;

    @Incoming("borrow-requests")
    @Outgoing("borrow-results")
    public Record<String, BorrowResult> borrow(BorrowRequest request) {
        Optional<BorrowResult> earlier = processed.find(request.requestId());
        if (earlier.isPresent()) {
            Log.infof("Request %s: DUPLICATE, sending the same answer again (%s)",
                    request.requestId(), earlier.get().status());
            return Record.of(request.isbn(), earlier.get());
        }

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

        processed.remember(result);
        Log.infof("Result  %s: %s - %s", result.requestId(), result.status(), result.message());
        // Kafka key = ISBN (same partition as the request), value = JSON of BorrowResult
        return Record.of(request.isbn(), result);
    }
}
