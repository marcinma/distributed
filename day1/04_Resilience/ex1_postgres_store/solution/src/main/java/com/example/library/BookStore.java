package com.example.library;

import io.quarkus.logging.Log;
import io.quarkus.panache.common.Sort;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.transaction.Transactional;

import java.util.List;
import java.util.Optional;

/**
 * Book store backed by PostgreSQL (exercise 04/ex1).
 *
 * Same public methods and exceptions as the in-memory version of exercise 03/ex2,
 * so LibraryResource does not change. The data now survives a restart of the server.
 *
 * NOTE: borrow() and returnBook() use "read, check, write". Two parallel requests can both read
 * borrowed = false and both succeed. Exercise 04/ex2 fixes this.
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

    /** All books, sorted by ISBN. */
    public List<Book> list() {
        return BookEntity.<BookEntity>listAll(Sort.by("isbn")).stream()
                .map(BookEntity::toBook)
                .toList();
    }

    /** One book, or empty if the ISBN is unknown. */
    public Optional<Book> find(String isbn) {
        return BookEntity.<BookEntity>findByIdOptional(isbn).map(BookEntity::toBook);
    }

    /**
     * Adds a new, not borrowed book.
     *
     * @throws BookAlreadyExistsException a book with this ISBN exists already
     */
    @Transactional
    public Book addBook(String isbn, String title) {
        BookEntity existing = BookEntity.findById(isbn);
        if (existing != null) {
            throw new BookAlreadyExistsException("Book " + isbn + " exists already (" + existing.title + ")");
        }
        BookEntity e = new BookEntity();
        e.isbn = isbn;
        e.title = title;
        e.borrowed = false;
        e.persist();
        Log.infof("Added: %s - %s", isbn, title);
        return e.toBook();
    }

    /**
     * Borrows a book and returns the updated book.
     * The change is written to the database when the transaction commits (end of the method).
     *
     * @throws BookNotFoundException        unknown ISBN
     * @throws BookAlreadyBorrowedException the book is already borrowed
     */
    @Transactional
    public Book borrow(String isbn) {
        BookEntity e = BookEntity.findById(isbn);                  // 1. read
        if (e == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }
        if (e.borrowed) {                                          // 2. check
            throw new BookAlreadyBorrowedException(
                    "Book " + isbn + " (" + e.title + ") is already borrowed");
        }
        e.borrowed = true;                                         // 3. write (UPDATE at commit)
        Log.infof("Borrowed: %s - %s", isbn, e.title);
        return e.toBook();
    }

    /**
     * Returns a borrowed book and gives back the updated book.
     *
     * @throws BookNotFoundException    unknown ISBN
     * @throws BookNotBorrowedException the book is not borrowed
     */
    @Transactional
    public Book returnBook(String isbn) {
        BookEntity e = BookEntity.findById(isbn);
        if (e == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }
        if (!e.borrowed) {
            throw new BookNotBorrowedException("Book " + isbn + " (" + e.title + ") is not borrowed");
        }
        e.borrowed = false;
        Log.infof("Returned: %s - %s", isbn, e.title);
        return e.toBook();
    }
}
