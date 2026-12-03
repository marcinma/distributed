package com.example.library;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Idempotent consumer (exercise 01/ex1): remembers the answer to every request id.
 *
 * Kafka delivers "at least once": after a crash or a rebalance the same request can be read again,
 * and a client can also send the same request twice (retry after a timeout). Without this class the
 * second copy gets a different answer (ALREADY_BORROWED instead of BORROWED).
 * With it, every copy of a request gets the SAME answer, and the book is borrowed only once.
 *
 * In memory only, and limited to the last N request ids (LRU). After a restart it is empty again –
 * a real service keeps this table in its database, in the same transaction as the business change.
 */
@ApplicationScoped
public class ProcessedRequests {

    private final Map<String, BorrowResult> answers;

    @Inject
    public ProcessedRequests(@ConfigProperty(name = "library.processed-requests.max", defaultValue = "1000") int max) {
        // accessOrder=true + removeEldestEntry = a small LRU cache
        this.answers = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, BorrowResult> eldest) {
                return size() > max;
            }
        };
    }

    /** The answer given earlier to this request id, if any. */
    public synchronized Optional<BorrowResult> find(String requestId) {
        return requestId == null ? Optional.empty() : Optional.ofNullable(answers.get(requestId));
    }

    /** Stores the answer, so a copy of the request gets the same one. */
    public synchronized void remember(BorrowResult result) {
        if (result.requestId() != null) {
            answers.put(result.requestId(), result);
        }
    }
}
