package com.example.library;

/** A book in the library (same fields as the gRPC message: isbn, title, borrowed state). */
public record Book(String isbn, String title, boolean borrowed) {
}
