package com.example.library;

import io.grpc.Status;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory book store shared by the protobuf and the Avro gRPC services,
 * so both clients see the same borrow state.
 */
public class BookStore {

    /** One book, independent of protobuf or Avro. */
    public record Entry(String isbn, String title, boolean borrowed) {
    }

    /** In-memory "dictionary": ISBN -> book. */
    private final Map<String, Entry> books = new ConcurrentHashMap<>();

    public BookStore() {
        add("978-0132350884", "Clean Code");
        add("978-0201633610", "Design Patterns");
        add("978-0134685991", "Effective Java");
        add("978-1617294945", "Spring in Action");
        add("978-0596007126", "Head First Design Patterns");
    }

    private void add(String isbn, String title) {
        books.put(isbn, new Entry(isbn, title, false));
    }

    /** All books, sorted by ISBN. */
    public List<Entry> list() {
        return books.values().stream()
                .sorted(Comparator.comparing(Entry::isbn))
                .toList();
    }

    /**
     * Borrows a book and returns the updated entry.
     *
     * @throws io.grpc.StatusRuntimeException NOT_FOUND for an unknown ISBN,
     *                                        FAILED_PRECONDITION if the book is already borrowed
     */
    public Entry borrow(String isbn) {
        Entry current = books.get(isbn);
        if (current == null) {
            throw Status.NOT_FOUND
                    .withDescription("No book with ISBN " + isbn)
                    .asRuntimeException();
        }

        Entry borrowed = new Entry(current.isbn(), current.title(), true);

        // Atomic check-and-set: only succeeds if the book is still not borrowed.
        // This also protects against two clients borrowing the same book at the same time.
        if (current.borrowed() || !books.replace(isbn, current, borrowed)) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Book " + isbn + " (" + current.title() + ") is already borrowed")
                    .asRuntimeException();
        }

        System.out.println("Borrowed: " + isbn + " - " + current.title());
        return borrowed;
    }

    /**
     * Returns a borrowed book and gives back the updated entry.
     *
     * @throws io.grpc.StatusRuntimeException NOT_FOUND for an unknown ISBN,
     *                                        FAILED_PRECONDITION if the book is not borrowed
     */
    public Entry returnBook(String isbn) {
        Entry current = books.get(isbn);
        if (current == null) {
            throw Status.NOT_FOUND
                    .withDescription("No book with ISBN " + isbn)
                    .asRuntimeException();
        }

        Entry returned = new Entry(current.isbn(), current.title(), false);

        // Same atomic check-and-set as in borrow(), the other way round.
        if (!current.borrowed() || !books.replace(isbn, current, returned)) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Book " + isbn + " (" + current.title() + ") is not borrowed")
                    .asRuntimeException();
        }

        System.out.println("Returned: " + isbn + " - " + current.title());
        return returned;
    }
}
