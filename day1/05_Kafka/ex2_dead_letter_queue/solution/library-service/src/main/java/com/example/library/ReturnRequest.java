package com.example.library;

/**
 * Message on topic "return-requests" (client -> library), JSON, Kafka key = isbn.
 *
 * @param requestId correlation id, chosen by the client; copied into the answer
 * @param isbn      book to return
 */
public record ReturnRequest(String requestId, String isbn) {
}
