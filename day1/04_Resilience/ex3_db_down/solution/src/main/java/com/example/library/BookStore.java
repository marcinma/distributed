package com.example.library;

import io.quarkus.logging.Log;
import io.quarkus.panache.common.Sort;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.persistence.PersistenceException;
import jakarta.transaction.Transactional;

import java.util.List;
import java.util.Optional;

/**
 * Book store backed by PostgreSQL, safe for parallel requests (exercise 04/ex2).
 *
 * borrow() and returnBook() use ONE conditional UPDATE ("... where borrowed = false").
 * The database checks and changes the row in one step, under a row lock, so only one of many
 * parallel requests can change it. All others update 0 rows and get HTTP 409.
 *
 * addBook() relies on the primary key: the database rejects a second row with the same ISBN.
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
        BookEntity e = new BookEntity();
        e.isbn = isbn;
        e.title = title;
        e.borrowed = false;
        try {
            // flush = send the INSERT now, so a primary key violation happens here and not at commit
            e.persistAndFlush();
        } catch (PersistenceException duplicate) {
            // Two parallel POSTs with the same ISBN: the primary key lets only one INSERT win.
            throw new BookAlreadyExistsException("Book " + isbn + " exists already");
        }
        Log.infof("Added: %s - %s", isbn, title);
        return e.toBook();
    }

    /**
     * Borrows a book and returns the updated book.
     *
     * @throws BookNotFoundException        unknown ISBN
     * @throws BookAlreadyBorrowedException the book is already borrowed
     */
    @Transactional
    public Book borrow(String isbn) {
        // Check and change in ONE statement:
        //   UPDATE books SET borrowed = true WHERE isbn = ? AND borrowed = false
        int updated = BookEntity.update("borrowed = true where isbn = ?1 and borrowed = false", isbn);
        if (updated == 1) {
            BookEntity e = BookEntity.findById(isbn);              // read the new state for the answer
            Log.infof("Borrowed: %s - %s", isbn, e.title);
            return e.toBook();
        }
        // 0 rows: either the ISBN does not exist or the book is already borrowed.
        BookEntity e = BookEntity.findById(isbn);
        if (e == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }
        throw new BookAlreadyBorrowedException("Book " + isbn + " (" + e.title + ") is already borrowed");
    }

    /**
     * Returns a borrowed book and gives back the updated book.
     *
     * @throws BookNotFoundException    unknown ISBN
     * @throws BookNotBorrowedException the book is not borrowed
     */
    @Transactional
    public Book returnBook(String isbn) {
        int updated = BookEntity.update("borrowed = false where isbn = ?1 and borrowed = true", isbn);
        if (updated == 1) {
            BookEntity e = BookEntity.findById(isbn);
            Log.infof("Returned: %s - %s", isbn, e.title);
            return e.toBook();
        }
        BookEntity e = BookEntity.findById(isbn);
        if (e == null) {
            throw new BookNotFoundException("No book with ISBN " + isbn);
        }
        throw new BookNotBorrowedException("Book " + isbn + " (" + e.title + ") is not borrowed");
    }
}
