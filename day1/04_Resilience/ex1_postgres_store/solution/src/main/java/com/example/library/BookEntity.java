package com.example.library;

import io.quarkus.hibernate.orm.panache.PanacheEntityBase;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * Row of the table "books" (created by Flyway, see db/migration/V1__create_books.sql).
 *
 * PanacheEntityBase gives static helpers: findById, listAll, persist, update, ...
 * Public fields are fine with Panache: Quarkus turns them into getters/setters at build time.
 *
 * The REST API still returns the record Book, so the JSON format does not change.
 */
@Entity
@Table(name = "books")
public class BookEntity extends PanacheEntityBase {

    @Id
    @Column(length = 20)
    public String isbn;

    @Column(nullable = false, length = 200)
    public String title;

    @Column(nullable = false)
    public boolean borrowed;

    public Book toBook() {
        return new Book(isbn, title, borrowed);
    }
}
