package com.example.library;

/** A book in the library (same fields as in the REST and gRPC examples: isbn, title, borrowed state). */
public record Book(String isbn, String title, boolean borrowed) {
}
