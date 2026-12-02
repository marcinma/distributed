package com.example.library;

import io.quarkus.logging.Log;
import jakarta.enterprise.context.ApplicationScoped;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory book store (same 5 books as the gRPC example).
 * One instance for the whole application. State is lost when the server stops.
 */
@ApplicationScoped
public class BookStore {

    /** Unknown ISBN -> HTTP 404. */
    public static class BookNotFoundException extends RuntimeException {
        public BookNotFoundException(String message) {
            super(message);
        }
    }

    /** Book already borrowed -> HTTP 409. */
    public static class BookAlreadyBorrowedException extends RuntimeException {
        public BookAlreadyBorrowedException(String message) {
            super(message);
        }
    }

    /** Book is not borrowed, so it cannot be returned -> HTTP 409. */
    public static class BookNotBorrowedException extends RuntimeException {
        public BookNotBorrowedException(String message) {
            super(message);
        }
    }

    /** A book with this ISBN exists already -> HTTP 409. */
    public static class BookAlreadyExistsException extends RuntimeException {
        public BookAlreadyExistsException(String message) {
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

    /** One book, or empty if the ISBN is unknown. */
    public Optional<Book> find(String isbn) {
        return Optional.ofNullable(books.get(isbn));
    }

    /**
     * Adds a new, not borrowed book.
     *
     * @throws BookAlreadyExistsException a book with this ISBN exists already
     */
    public Book addBook(String isbn, String title) {
        Book created = new Book(isbn, title, false);
        // Atomic: only one of two parallel calls with the same ISBN can add the book.
        Book existing = books.putIfAbsent(isbn, created);
        if (existing != null) {
            throw new BookAlreadyExistsException(
                    "Book " + isbn + " exists already (" + existing.title() + ")");
        }
        Log.infof("Added: %s - %s", isbn, title);
        return created;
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
        Book current = books.get(isbn);
        if (current == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }

        Book borrowed = new Book(current.isbn(), current.title(), true);

        // Atomic check-and-set: only succeeds if the book is still not borrowed.
        // This also protects against two clients borrowing the same book at the same time.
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
        Book current = books.get(isbn);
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
