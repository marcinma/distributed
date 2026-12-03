package com.example.library;

import com.example.library.BorrowResult.Status;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.logging.Log;
import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.kafka.KafkaRecord;
import io.smallrye.reactive.messaging.kafka.transactions.KafkaTransactions;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.OnOverflow;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Exactly-once processing (exercise 01/ex2): consume -> process -> produce in ONE Kafka transaction.
 *
 *   batch of borrow-requests  --process-->  results to borrow-results  +  offsets of the batch
 *                                           \______________ one Kafka transaction ______________/
 *
 * Commit: the results become visible (to read_committed consumers) AND the offsets move on – together.
 * Abort:  the results are thrown away AND the offsets stay where they were -> the batch is read again.
 *
 * Kafka transactions only cover Kafka. The in-memory BookStore is NOT rolled back on abort. That is why
 * ProcessedRequests (ex1) is still needed: the repeated batch gets the same answers, the book is not
 * borrowed twice.
 */
@ApplicationScoped
public class BorrowProcessor {

    @Inject
    BookStore store;

    @Inject
    ProcessedRequests processed;

    @Inject
    ObjectMapper json;

    /** Transactional producer of topic borrow-results (transactional.id in application.properties). */
    @Inject
    @Channel("borrow-results")
    @OnOverflow(value = OnOverflow.Strategy.BUFFER, bufferSize = 500)   // records wait here until commit
    KafkaTransactions<String> results;

    /** ISBN for the simulated crash (empty = off). */
    @ConfigProperty(name = "library.fail-once-isbn")
    Optional<String> failOnceIsbn;

    /** Request ids that already had their simulated crash. */
    private final Set<String> alreadyFailed = ConcurrentHashMap.newKeySet();

    @Incoming("borrow-requests")
    public Uni<Void> borrowBatch(Message<List<String>> batch) {
        // withTransactionAndAck(batch, ...): begin transaction -> our function -> add the batch offsets -> commit.
        // If the function throws or its Uni fails, the transaction is aborted and the batch is nacked;
        // the returned Uni still succeeds, so the stream goes on and the batch is read again.
        return results.withTransactionAndAck(batch, emitter -> {
            Log.infof("Transaction start: %d request(s)", batch.getPayload().size());
            boolean crash = false;

            for (String value : batch.getPayload()) {
                BorrowResult result = handle(value);
                if (result == null) {
                    continue;   // not valid JSON: skipped (its offset is still committed with the batch)
                }
                emitter.send(KafkaRecord.of(result.isbn(), toJson(result)));
                crash |= shouldCrash(result);
            }

            if (crash) {
                Log.warn("Simulated crash BEFORE commit -> transaction aborted, the batch will be read again");
                throw new IllegalStateException("Simulated crash before commit");
            }
            Log.info("Transaction commit");
            return Uni.createFrom().voidItem();
        });
    }

    /** One request (JSON) -> answer. Same logic as ex1, including the duplicate check. */
    private BorrowResult handle(String value) {
        BorrowRequest request;
        try {
            request = json.readValue(value, BorrowRequest.class);
        } catch (Exception e) {
            Log.warnf("Skipping invalid request: %s", value);
            return null;
        }

        Optional<BorrowResult> earlier = processed.find(request.requestId());
        if (earlier.isPresent()) {
            Log.infof("Request %s: DUPLICATE, same answer again (%s)", request.requestId(), earlier.get().status());
            return earlier.get();
        }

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
        Log.infof("Request %s: %s - %s", result.requestId(), result.status(), result.message());
        return result;
    }

    /** True once per request id for the configured ISBN. */
    private boolean shouldCrash(BorrowResult result) {
        return failOnceIsbn.isPresent()
                && failOnceIsbn.get().equals(result.isbn())
                && result.requestId() != null
                && alreadyFailed.add(result.requestId());
    }

    private String toJson(BorrowResult result) {
        try {
            return json.writeValueAsString(result);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot write JSON for " + result, e);
        }
    }
}
