package com.example.library;

import com.example.library.BorrowResult.Status;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.typesafe.config.Config;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.kafka.CommitterSettings;
import org.apache.pekko.kafka.ConsumerMessage;
import org.apache.pekko.kafka.ConsumerSettings;
import org.apache.pekko.kafka.ProducerMessage;
import org.apache.pekko.kafka.ProducerSettings;
import org.apache.pekko.kafka.Subscriptions;
import org.apache.pekko.kafka.javadsl.Consumer;
import org.apache.pekko.kafka.javadsl.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Kafka -> book actors -> Kafka, as one Pekko Stream:
 *
 *   committableSource(borrow-requests)          read a request (offset not committed yet)
 *     -> mapAsync: ask BookActor(isbn)          sharding routes it to the node that owns this ISBN
 *     -> committableSink(borrow-results)        write the result, THEN commit the request offset
 *
 * Exercise 02/ex3: a borrow with a memberId is a small SAGA over two actors:
 *   MemberActor.Reserve -> BookActor.Borrow -> (if the borrow failed) MemberActor.Release = compensation.
 * A successful return with a memberId also releases the member's slot.
 *
 * Exercise 02/ex1: the same stream also reads return-requests; the source topic decides the command
 * (Borrow or Return) and the result topic (borrow-results or return-results).
 *
 * All library nodes use the same consumer group "library-service", so Kafka splits the partitions between them.
 * A request can be read on library-1 while its BookActor lives on library-2 – sharding handles that.
 */
public final class BorrowStream {

    private static final Logger log = LoggerFactory.getLogger(BorrowStream.class);

    static final String REQUESTS_TOPIC = "borrow-requests";
    static final String RESULTS_TOPIC = "borrow-results";
    /** Exercise 02/ex1: return requests and their answers (same JSON as borrow). */
    static final String RETURN_REQUESTS_TOPIC = "return-requests";
    static final String RETURN_RESULTS_TOPIC = "return-results";

    /** Up to 4 asks in flight; results are still written in input order. */
    private static final int PARALLELISM = 4;

    private static final ObjectMapper JSON = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final ClusterSharding sharding;
    private final Duration askTimeout;

    private BorrowStream(ClusterSharding sharding, Duration askTimeout) {
        this.sharding = sharding;
        this.askTimeout = askTimeout;
    }

    /** Starts the stream. If it fails, the JVM exits with code 1 (Docker restarts it; uncommitted requests are read again). */
    public static void start(ActorSystem<?> system, ClusterSharding sharding) {
        Config config = system.settings().config();
        Duration askTimeout = config.getDuration("library.ask-timeout");

        // Kafka addresses, group id etc. come from application.conf (pekko.kafka.consumer / producer)
        ConsumerSettings<String, String> consumerSettings = ConsumerSettings.create(
                config.getConfig("pekko.kafka.consumer"), new StringDeserializer(), new StringDeserializer());
        ProducerSettings<String, String> producerSettings = ProducerSettings.create(
                config.getConfig("pekko.kafka.producer"), new StringSerializer(), new StringSerializer());
        CommitterSettings committerSettings = CommitterSettings.create(config.getConfig("pekko.kafka.committer"));

        BorrowStream stream = new BorrowStream(sharding, askTimeout);

        Consumer.DrainingControl<Done> control = Consumer
                .committableSource(consumerSettings, Subscriptions.topics(REQUESTS_TOPIC, RETURN_REQUESTS_TOPIC))
                .mapAsync(PARALLELISM, stream::handle)
                .toMat(Producer.committableSink(producerSettings, committerSettings), Consumer::createDrainingControl)
                .run(system);

        log.info("Kafka stream started on {}: {} + {} -> BookActor -> {} / {}", LibraryMain.NODE,
                REQUESTS_TOPIC, RETURN_REQUESTS_TOPIC, RESULTS_TOPIC, RETURN_RESULTS_TOPIC);

        control.streamCompletion().whenComplete((done, error) -> {
            if (error != null) {
                log.error("Kafka stream failed, exiting so Docker restarts the node", error);
                // Exit from a new thread: System.exit blocks until the shutdown hooks (Pekko) are done.
                new Thread(() -> System.exit(1)).start();
            }
        });
    }

    /**
     * One Kafka record -> ask the book actor -> envelope with the result.
     * Envelope = what to write to Kafka + which request offset to commit afterwards.
     */
    private CompletionStage<ProducerMessage.Envelope<String, String, ConsumerMessage.Committable>> handle(
            ConsumerMessage.CommittableMessage<String, String> message) {

        ConsumerMessage.Committable offset = message.committableOffset();
        boolean isReturn = RETURN_REQUESTS_TOPIC.equals(message.record().topic());
        String resultsTopic = isReturn ? RETURN_RESULTS_TOPIC : RESULTS_TOPIC;

        BorrowRequest request;
        try {
            request = JSON.readValue(message.record().value(), BorrowRequest.class);
        } catch (Exception e) {
            // Not valid JSON: skip it, but still commit its offset (write nothing).
            log.warn("Skipping invalid request on {}: {}", LibraryMain.NODE, message.record().value());
            return CompletableFuture.completedFuture(
                    ProducerMessage.<String, String, ConsumerMessage.Committable>passThrough(offset));
        }

        log.info("{} request {} for {} read from Kafka on {} (partition {})", isReturn ? "Return" : "Borrow",
                request.requestId(), request.isbn(), LibraryMain.NODE, message.record().partition());

        if (request.isbn() == null || request.isbn().isBlank()) {
            return CompletableFuture.completedFuture(
                    result(resultsTopic, request, new BookActor.Reply(Status.NOT_FOUND, "No ISBN in request", null), offset));
        }

        boolean withMember = request.memberId() != null && !request.memberId().isBlank();
        CompletionStage<BookActor.Reply> reply;
        if (isReturn) {
            reply = askBook(request, true);
            if (withMember) {
                // After a successful return the member gets the slot back
                reply = reply.thenCompose(r -> r.status() == Status.RETURNED
                        ? release(request).thenApply(released -> r)
                        : CompletableFuture.completedFuture(r));
            }
        } else {
            reply = withMember ? borrowSaga(request) : askBook(request, false);
        }
        return reply.thenApply(r -> result(resultsTopic, request, r, offset));
    }

    /** Borrow or return at the book actor (it may live on this node or on another one). */
    private CompletionStage<BookActor.Reply> askBook(BorrowRequest request, boolean isReturn) {
        EntityRef<BookActor.Command> book = sharding.entityRefFor(BookActor.TYPE_KEY, request.isbn());
        return book.<BookActor.Reply>ask(replyTo -> isReturn
                ? new BookActor.Return(request.requestId(), replyTo)
                : new BookActor.Borrow(request.requestId(), replyTo), askTimeout);
    }

    /**
     * Exercise 02/ex3 – the borrow saga:
     *   1. reserve a slot at the member         -> no slot: LIMIT_REACHED, stop (nothing to undo)
     *   2. borrow the book                       -> BORROWED: done
     *   3. borrow failed (or timed out)          -> release the slot again (compensation), if step 1 created it
     */
    private CompletionStage<BookActor.Reply> borrowSaga(BorrowRequest request) {
        EntityRef<MemberActor.Command> member = sharding.entityRefFor(MemberActor.TYPE_KEY, request.memberId());

        return member.<MemberActor.Reply>ask(
                        replyTo -> new MemberActor.Reserve(request.requestId(), request.isbn(), replyTo), askTimeout)
                .thenCompose(reserved -> {
                    if (!reserved.ok()) {
                        log.info("Saga {}: step 1 failed ({}) -> LIMIT_REACHED", request.requestId(), reserved.message());
                        return CompletableFuture.completedFuture(
                                new BookActor.Reply(Status.LIMIT_REACHED, reserved.message(), null));
                    }
                    log.info("Saga {}: step 1 ok ({}), step 2: borrow {}", request.requestId(), reserved.message(), request.isbn());

                    return askBook(request, false)
                            // Book actor not reachable: compensate, then fail -> stream restarts, request is read again
                            .exceptionallyCompose(error -> compensate(request, reserved)
                                    .thenCompose(done -> CompletableFuture.<BookActor.Reply>failedFuture(error)))
                            .thenCompose(bookReply -> {
                                if (bookReply.status() == Status.BORROWED) {
                                    log.info("Saga {}: step 2 ok -> done", request.requestId());
                                    return CompletableFuture.completedFuture(bookReply);
                                }
                                log.info("Saga {}: step 2 failed ({}) -> compensation", request.requestId(), bookReply.status());
                                return compensate(request, reserved).thenApply(done -> bookReply);
                            });
                });
    }

    /** Compensation of step 1 – only if step 1 really created the slot (see MemberActor.Reply.newlyReserved). */
    private CompletionStage<MemberActor.Reply> compensate(BorrowRequest request, MemberActor.Reply reserved) {
        if (!reserved.newlyReserved()) {
            return CompletableFuture.completedFuture(reserved);
        }
        return release(request);
    }

    private CompletionStage<MemberActor.Reply> release(BorrowRequest request) {
        EntityRef<MemberActor.Command> member = sharding.entityRefFor(MemberActor.TYPE_KEY, request.memberId());
        return member.<MemberActor.Reply>ask(
                replyTo -> new MemberActor.Release(request.requestId(), request.isbn(), replyTo), askTimeout);
    }

    /** Builds the Kafka record for the results topic (key = isbn, value = BorrowResult as JSON). */
    private static ProducerMessage.Envelope<String, String, ConsumerMessage.Committable> result(
            String topic, BorrowRequest request, BookActor.Reply reply, ConsumerMessage.Committable offset) {

        Book book = switch (reply.status()) {
            case BORROWED -> new Book(request.isbn(), reply.title(), true);
            case RETURNED -> new Book(request.isbn(), reply.title(), false);
            default -> null;
        };
        BorrowResult result = new BorrowResult(request.requestId(), request.isbn(), reply.status(), reply.message(), book);

        String json;
        try {
            json = JSON.writeValueAsString(result);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot write JSON for " + result, e);
        }
        return ProducerMessage.<String, String, ConsumerMessage.Committable>single(
                new ProducerRecord<>(topic, request.isbn(), json), offset);
    }
}
