package com.example.library;

import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory book store (same 5 books and same borrow logic as the REST example).
 * One instance for the whole application. State is lost when the service stops.
 *
 * Exercise 05/ex1: returnBook() added (same logic as 03_REST/ex1).
 */
@ApplicationScoped
public class BookStore {

    /** Unknown ISBN -> status NOT_FOUND. */
    public static class BookNotFoundException extends RuntimeException {
        public BookNotFoundException(String message) {
            super(message);
        }
    }

    /** Book already borrowed -> status ALREADY_BORROWED. */
    public static class BookAlreadyBorrowedException extends RuntimeException {
        public BookAlreadyBorrowedException(String message) {
            super(message);
        }
    }

    /** Book is not borrowed, so it cannot be returned -> status NOT_BORROWED. */
    public static class BookNotBorrowedException extends RuntimeException {
        public BookNotBorrowedException(String message) {
            super(message);
        }
    }

    /** In-memory "dictionary": ISBN -> book. */
    private final Map<String, Book> books = new ConcurrentHashMap<>();

    public BookStore() {
        add("978-0132350884", "Clean Code");
        add("978-0201633610", "Design Patterns");
        add("978-0134685991", "Effective Java");
        add("978-1617294945", "Spring in Action");
        add("978-0596007126", "Head First Design Patterns");
    }

    private void add(String isbn, String title) {
        books.put(isbn, new Book(isbn, title, false));
    }

    /** All books, sorted by ISBN. */
    public List<Book> list() {
        return books.values().stream()
                .sorted(Comparator.comparing(Book::isbn))
                .toList();
    }

    /**
     * Borrows a book and returns the updated book.
     *
     * @throws BookNotFoundException        unknown ISBN
     * @throws BookAlreadyBorrowedException the book is already borrowed
     */
    public Book borrow(String isbn) {
        Book current = isbn == null ? null : books.get(isbn);
        if (current == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }

        Book borrowed = new Book(current.isbn(), current.title(), true);

        // Atomic check-and-set: only succeeds if the book is still not borrowed.
        if (current.borrowed() || !books.replace(isbn, current, borrowed)) {
            throw new BookAlreadyBorrowedException(
                    "Book " + isbn + " (" + current.title() + ") is already borrowed");
        }

        Log.infof("Borrowed: %s - %s", isbn, current.title());
        return borrowed;
    }

    /**
     * Returns a borrowed book and gives back the updated book.
     *
     * @throws BookNotFoundException    unknown ISBN
     * @throws BookNotBorrowedException the book is not borrowed
     */
    public Book returnBook(String isbn) {
        Book current = isbn == null ? null : books.get(isbn);
        if (current == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }

        Book returned = new Book(current.isbn(), current.title(), false);

        // Same atomic check-and-set as in borrow(), the other way round.
        if (!current.borrowed() || !books.replace(isbn, current, returned)) {
            throw new BookNotBorrowedException(
                    "Book " + isbn + " (" + current.title() + ") is not borrowed");
        }

        Log.infof("Returned: %s - %s", isbn, current.title());
        return returned;
    }
}
