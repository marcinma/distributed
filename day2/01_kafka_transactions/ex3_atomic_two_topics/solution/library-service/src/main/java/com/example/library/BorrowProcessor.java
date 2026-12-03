package com.example.library;

import com.example.library.BorrowResult.Status;
import com.example.library.ProcessedRequests.Outcome;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.logging.Log;
import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.kafka.api.OutgoingKafkaRecordMetadata;
import io.smallrye.reactive.messaging.kafka.transactions.KafkaTransactions;
import io.smallrye.reactive.messaging.kafka.transactions.TransactionalEmitter;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.eclipse.microprofile.reactive.messaging.OnOverflow;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Exercise 01/ex3: one Kafka transaction writes to TWO topics.
 *
 *   batch of borrow-requests --> answers to borrow-results
 *                            --> BOOK_BORROWED events to book-events
 *                            --> offsets of the batch
 *   \______________________ one Kafka transaction ______________________/
 *
 * A read_committed consumer sees an answer "BORROWED" if and only if it can also see the event –
 * never one without the other. On abort neither is visible and the batch is read again.
 */
@ApplicationScoped
public class BorrowProcessor {

    static final String RESULTS_TOPIC = "borrow-results";
    static final String EVENTS_TOPIC = "book-events";

    @Inject
    BookStore store;

    @Inject
    ProcessedRequests processed;

    @Inject
    ObjectMapper json;

    /** Transactional producer. Its channel is bound to borrow-results; the metadata can choose another topic. */
    @Inject
    @Channel("borrow-results")
    @OnOverflow(value = OnOverflow.Strategy.BUFFER, bufferSize = 1000)   // results + events wait here until commit
    KafkaTransactions<String> producer;

    @ConfigProperty(name = "library.fail-once-isbn")
    Optional<String> failOnceIsbn;

    private final Set<String> alreadyFailed = ConcurrentHashMap.newKeySet();

    @Incoming("borrow-requests")
    public Uni<Void> borrowBatch(Message<List<String>> batch) {
        return producer.withTransactionAndAck(batch, emitter -> {
            Log.infof("Transaction start: %d request(s)", batch.getPayload().size());
            boolean crash = false;

            for (String value : batch.getPayload()) {
                Outcome outcome = handle(value);
                if (outcome == null) {
                    continue;
                }
                BorrowResult result = outcome.result();
                send(emitter, RESULTS_TOPIC, result.isbn(), result);
                if (outcome.event() != null) {
                    send(emitter, EVENTS_TOPIC, result.isbn(), outcome.event());
                }
                crash |= shouldCrash(result);
            }

            if (crash) {
                Log.warn("Simulated crash BEFORE commit -> answers AND events of this batch are aborted");
                throw new IllegalStateException("Simulated crash before commit");
            }
            Log.info("Transaction commit (answers + events + offsets)");
            return Uni.createFrom().voidItem();
        });
    }

    /** One request -> answer + event. A known request id gives exactly the stored outcome again. */
    private Outcome handle(String value) {
        BorrowRequest request;
        try {
            request = json.readValue(value, BorrowRequest.class);
        } catch (Exception e) {
            Log.warnf("Skipping invalid request: %s", value);
            return null;
        }

        Optional<Outcome> earlier = processed.find(request.requestId());
        if (earlier.isPresent()) {
            Log.infof("Request %s: DUPLICATE, same answer and same event id again", request.requestId());
            return earlier.get();
        }

        BorrowResult result;
        BookEvent event = null;
        try {
            Book book = store.borrow(request.isbn());
            result = new BorrowResult(request.requestId(), request.isbn(), Status.BORROWED,
                    "Borrowed " + book.title(), book);
            event = BookEvent.borrowed(result);
        } catch (BookStore.BookNotFoundException e) {
            result = new BorrowResult(request.requestId(), request.isbn(), Status.NOT_FOUND, e.getMessage(), null);
        } catch (BookStore.BookAlreadyBorrowedException e) {
            result = new BorrowResult(request.requestId(), request.isbn(), Status.ALREADY_BORROWED, e.getMessage(), null);
        }

        Outcome outcome = new Outcome(result, event);
        processed.remember(request.requestId(), outcome);
        Log.infof("Request %s: %s - %s%s", result.requestId(), result.status(), result.message(),
                event == null ? "" : " (+ event " + event.eventId() + ")");
        return outcome;
    }

    /** Sends one JSON record to the given topic (key = isbn) inside the open transaction. */
    private void send(TransactionalEmitter<String> emitter, String topic, String key, Object value) {
        OutgoingKafkaRecordMetadata<String> metadata = OutgoingKafkaRecordMetadata.<String>builder()
                .withTopic(topic)
                .withKey(key)
                .build();
        emitter.send(Message.of(toJson(value), Metadata.of(metadata)));
    }

    private boolean shouldCrash(BorrowResult result) {
        return failOnceIsbn.isPresent()
                && failOnceIsbn.get().equals(result.isbn())
                && result.requestId() != null
                && alreadyFailed.add(result.requestId());
    }

    private String toJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot write JSON for " + value, e);
        }
    }
}
