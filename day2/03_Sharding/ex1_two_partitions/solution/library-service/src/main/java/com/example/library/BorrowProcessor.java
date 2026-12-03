package com.example.library;

import com.example.library.BorrowResult.Status;
import io.quarkus.logging.Log;
import io.smallrye.reactive.messaging.kafka.Record;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Outgoing;

/**
 * Kafka version of "PUT /books/{isbn}/borrow".
 *
 *   topic borrow-requests  --(BorrowRequest)-->  borrow()  --(BorrowResult)-->  topic borrow-results
 *
 * Exercise 03/ex1 – sharding with Kafka partitions:
 * borrow-requests has 2 partitions, key = ISBN. Two instances (library-1, library-2) share the consumer
 * group "library-service", so Kafka gives each instance ONE partition. All requests for one ISBN go to the
 * same partition, so they are always handled by the same instance – its in-memory BookStore is the
 * "shard" for these books. The answer says which instance and partition handled the request.
 */
@ApplicationScoped
public class BorrowProcessor {

    @Inject
    BookStore store;

    /** library-1 / library-2 (env LIBRARY_INSTANCE). */
    @ConfigProperty(name = "library.instance")
    String instance;

    @Incoming("borrow-requests")
    @Outgoing("borrow-results")
    public Record<String, BorrowResult> borrow(ConsumerRecord<String, BorrowRequest> record) {
        BorrowRequest request = record.value();
        String where = instance + ", partition " + record.partition();
        Log.infof("Request %s: borrow %s (key %s) on %s", request.requestId(), request.isbn(), record.key(), where);

        BorrowResult result;
        try {
            Book book = store.borrow(request.isbn());
            result = new BorrowResult(request.requestId(), request.isbn(), Status.BORROWED,
                    "Borrowed " + book.title() + " [" + where + "]", book);
        } catch (BookStore.BookNotFoundException e) {
            result = new BorrowResult(request.requestId(), request.isbn(), Status.NOT_FOUND,
                    e.getMessage() + " [" + where + "]", null);
        } catch (BookStore.BookAlreadyBorrowedException e) {
            result = new BorrowResult(request.requestId(), request.isbn(), Status.ALREADY_BORROWED,
                    e.getMessage() + " [" + where + "]", null);
        }

        Log.infof("Result  %s: %s - %s", result.requestId(), result.status(), result.message());
        // Kafka key = ISBN, value = JSON of BorrowResult
        return Record.of(request.isbn(), result);
    }
}
