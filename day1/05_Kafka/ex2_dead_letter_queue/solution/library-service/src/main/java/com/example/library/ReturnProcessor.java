package com.example.library;

import com.example.library.ReturnResult.Status;
import io.quarkus.logging.Log;
import io.smallrye.reactive.messaging.kafka.Record;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Outgoing;

/**
 * Kafka version of "PUT /books/{isbn}/return" (exercise 05/ex1).
 *
 *   topic return-requests  --(ReturnRequest)-->  returnBook()  --(ReturnResult)-->  topic return-results
 *
 * Same pattern as BorrowProcessor: the incoming offset is committed only after the result was written.
 * Invalid requests go to the dead letter topic return-requests-dlq (exercise 05/ex2).
 */
@ApplicationScoped
public class ReturnProcessor {

    @Inject
    BookStore store;

    @Incoming("return-requests")
    @Outgoing("return-results")
    public Record<String, ReturnResult> returnBook(ReturnRequest request) {
        // Exercise 05/ex2: poison message -> exception -> dead letter topic return-requests-dlq
        RequestValidator.check(request == null ? null : request.requestId(),
                request == null ? null : request.isbn());

        Log.infof("Request %s: return %s", request.requestId(), request.isbn());

        ReturnResult result;
        try {
            Book book = store.returnBook(request.isbn());
            result = new ReturnResult(request.requestId(), request.isbn(), Status.RETURNED,
                    "Returned " + book.title(), book);
        } catch (BookStore.BookNotFoundException e) {
            result = new ReturnResult(request.requestId(), request.isbn(), Status.NOT_FOUND, e.getMessage(), null);
        } catch (BookStore.BookNotBorrowedException e) {
            result = new ReturnResult(request.requestId(), request.isbn(), Status.NOT_BORROWED, e.getMessage(), null);
        }

        Log.infof("Result  %s: %s - %s", result.requestId(), result.status(), result.message());
        // Kafka key = ISBN: all return results of one book go to the same partition, in order.
        // (There is no order between the two topics borrow-* and return-*.)
        return Record.of(request.isbn(), result);
    }
}
