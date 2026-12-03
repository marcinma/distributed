package com.example.library;

/**
 * Copy of library-service/BorrowRequest.java (same JSON format).
 *
 * Message on topic "borrow-requests" (client -> library), JSON, Kafka key = isbn.
 *
 * @param requestId correlation id, chosen by the client; copied into the answer
 * @param isbn      book to borrow
 * @param memberId  who borrows (exercise 02/ex3); null = no member check
 */
public record BorrowRequest(String requestId, String isbn, String memberId) {
}
