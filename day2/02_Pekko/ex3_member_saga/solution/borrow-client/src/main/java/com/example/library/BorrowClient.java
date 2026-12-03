package com.example.library;

import io.quarkus.logging.Log;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.reactive.messaging.kafka.KafkaConsumerRebalanceListener;
import io.smallrye.reactive.messaging.kafka.Record;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;
import org.eclipse.microprofile.reactive.messaging.Incoming;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Request / reply over two Kafka topics:
 *
 *   borrow()  --(BorrowRequest, key = isbn)-->  topic borrow-requests   (publisher, Emitter)
 *   onResult() <--(BorrowResult)--              topic borrow-results    (subscriber, @Incoming)
 *
 * The results topic is shared by all clients, so every client sees every result.
 * The requestId (correlation id) tells which result belongs to which request.
 */
@ApplicationScoped
public class BorrowClient {

    /** Publisher for topic borrow-requests. Record = Kafka key + value. */
    @Inject
    @Channel("borrow-requests")
    Emitter<Record<String, BorrowRequest>> requests;

    /** Open requests: requestId -> future, completed by onResult(). */
    private final Map<String, CompletableFuture<BorrowResult>> pending = new ConcurrentHashMap<>();

    /** Completed when the consumer of borrow-results has its partitions (= is really subscribed). */
    private final CompletableFuture<Void> subscribed = new CompletableFuture<>();

    /**
     * Sends a borrow request and waits for the matching result.
     *
     * @throws TimeoutException no result within the timeout (for example library-service is not running)
     */
    public BorrowResult borrow(String isbn, String memberId, Duration timeout) throws Exception {
        // 1. Be subscribed to borrow-results before sending, so the answer cannot be missed.
        subscribed.get(timeout.toMillis(), TimeUnit.MILLISECONDS);

        // 2. Register the request, then publish it.
        String requestId = UUID.randomUUID().toString();
        CompletableFuture<BorrowResult> answer = new CompletableFuture<>();
        pending.put(requestId, answer);
        try {
            Log.infof("Send request %s: borrow %s for member %s", requestId, isbn, memberId);
            requests.send(Record.of(isbn, new BorrowRequest(requestId, isbn, memberId)))
                    .toCompletableFuture()
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);   // broker confirmed the write

            // 3. Wait for onResult() to complete the future.
            return answer.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            pending.remove(requestId);
        }
    }

    /** Subscriber for topic borrow-results. Ignores results of other clients' requests. */
    @Incoming("borrow-results")
    public void onResult(BorrowResult result) {
        if (result == null || result.requestId() == null) {
            return;
        }
        CompletableFuture<BorrowResult> answer = pending.get(result.requestId());
        if (answer != null) {
            answer.complete(result);
        }
    }

    /** Called by SubscriptionListener. A method, not a field write: "client" there is a CDI proxy. */
    void markSubscribed() {
        subscribed.complete(null);
    }

    /**
     * Rebalance listener of the borrow-results consumer (configured in application.properties).
     * Kafka calls it when the consumer gets its partitions.
     */
    @ApplicationScoped
    @Identifier("borrow-results-listener")
    public static class SubscriptionListener implements KafkaConsumerRebalanceListener {

        @Inject
        BorrowClient client;

        @Override
        public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
            Log.debugf("Subscribed to %s", partitions);
            client.markSubscribed();
        }
    }
}
