package com.example.library;

/**
 * Message on topic "return-results" (library -> clients), JSON, Kafka key = isbn.
 *
 * @param requestId same value as in the request, so the client can find its own answer
 * @param isbn      requested ISBN
 * @param status    outcome (REST mapping: RETURNED = 200, NOT_FOUND = 404, NOT_BORROWED = 409)
 * @param message   human readable text
 * @param book      updated book when status is RETURNED, otherwise null
 */
public record ReturnResult(String requestId, String isbn, Status status, String message, Book book) {

    public enum Status {
        RETURNED,
        NOT_FOUND,
        NOT_BORROWED
    }
}
