package com.example.library;

/**
 * Message on topic "borrow-results" (library -> clients), JSON, Kafka key = isbn.
 * Same format as in the Kafka example. Exercise 02/ex1: also used for topic "return-results".
 *
 * @param requestId same value as in the request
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
        // Exercise 02/ex1: answers on topic return-results (same JSON shape)
        RETURNED,
        NOT_BORROWED,
        // Exercise 02/ex3: the member already has the maximum number of books (saga step 1 failed)
        LIMIT_REACHED
    }
}
