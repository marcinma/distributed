package com.example.library;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Idempotent consumer (exercise 01/ex1), extended in ex3: remembers the whole OUTCOME of a request –
 * the answer and the event (if any). A repeated request (for example the batch of an aborted
 * transaction) produces exactly the same records again: same answer, same event id.
 *
 * In memory only, last N request ids (LRU).
 */
@ApplicationScoped
public class ProcessedRequests {

    /** Everything one request produced. event = null when nothing changed (NOT_FOUND, ALREADY_BORROWED). */
    public record Outcome(BorrowResult result, BookEvent event) {
    }

    private final Map<String, Outcome> outcomes;

    @Inject
    public ProcessedRequests(@ConfigProperty(name = "library.processed-requests.max", defaultValue = "1000") int max) {
        this.outcomes = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Outcome> eldest) {
                return size() > max;
            }
        };
    }

    public synchronized Optional<Outcome> find(String requestId) {
        return requestId == null ? Optional.empty() : Optional.ofNullable(outcomes.get(requestId));
    }

    public synchronized void remember(String requestId, Outcome outcome) {
        if (requestId != null) {
            outcomes.put(requestId, outcome);
        }
    }
}
