package com.example.library;

/**
 * Copy of library-service/BorrowResult.java (same JSON format).
 *
 * Message on topic "borrow-results" (library -> clients), JSON, Kafka key = isbn.
 *
 * @param requestId same value as in the request, so the client can find its own answer
 * @param isbn      requested ISBN
 * @param status    outcome (REST mapping: BORROWED = 200, NOT_FOUND = 404, ALREADY_BORROWED = 409)
 * @param message   human readable text
 * @param book      updated book when status is BORROWED, otherwise null
 */
public record BorrowResult(String requestId, String isbn, Status status, String message, Book book) {

    public enum Status {
        BORROWED,
        NOT_FOUND,
        ALREADY_BORROWED,
        // Exercise 02/ex1 + ex3: the library sends these too. A status that is missing here
        // would make the JSON reader fail, so the client must know all of them.
        RETURNED,
        NOT_BORROWED,
        LIMIT_REACHED
    }
}
