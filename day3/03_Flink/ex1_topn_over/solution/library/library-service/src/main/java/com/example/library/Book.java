package com.example.library;

/** A book in the Kafka JSON messages (same fields as in the REST, gRPC and Kafka examples). */
public record Book(String isbn, String title, boolean borrowed) {
}
