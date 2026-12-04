package com.example.library;

import java.util.Map;

/**
 * The 5 books of the library (same as the REST, gRPC and Kafka examples): ISBN -> title.
 * Only the "borrowed" state is stored (as events in PostgreSQL); the titles are fixed.
 */
public final class Catalog {

    private static final Map<String, String> TITLES = Map.of(
            "978-0132350884", "Clean Code",
            "978-0201633610", "Design Patterns",
            "978-0134685991", "Effective Java",
            "978-1617294945", "Spring in Action",
            "978-0596007126", "Head First Design Patterns");

    private Catalog() {
    }

    /** Title of the book, or null for an unknown ISBN. */
    public static String title(String isbn) {
        return isbn == null ? null : TITLES.get(isbn);
    }
}
