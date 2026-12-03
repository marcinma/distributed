package com.example.library;

/**
 * Message on topic "borrow-requests" (client -> library), JSON, Kafka key = isbn.
 * Same format as in the Kafka example.
 *
 * @param requestId correlation id, chosen by the client; copied into the answer
 * @param isbn      book to borrow
 * @param memberId  who borrows (exercise 02/ex3). Optional: requests without it skip the member check.
 */
public record BorrowRequest(String requestId, String isbn, String memberId) {
}
