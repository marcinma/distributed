-- Library tables (same as the Spark example) + what Debezium needs.
-- The postgres container runs db/*.sql once, in name order,
-- when its data directory is empty (first start after "docker compose down").

CREATE TABLE books (
    isbn     VARCHAR(20)  PRIMARY KEY,
    title    VARCHAR(255) NOT NULL,
    borrowed BOOLEAN      NOT NULL DEFAULT FALSE   -- TRUE while the book has an open borrowing
);

-- One row per borrowing. returned_at IS NULL = the book is still borrowed.
CREATE TABLE borrowings (
    id          BIGSERIAL    PRIMARY KEY,
    isbn        VARCHAR(20)  NOT NULL REFERENCES books (isbn),
    borrower    VARCHAR(100) NOT NULL,
    borrowed_at TIMESTAMP    NOT NULL,
    returned_at TIMESTAMP
);

-- REPLICA IDENTITY FULL: PostgreSQL writes the whole old row into the WAL on UPDATE and DELETE.
-- Then Debezium can fill "before" with all columns. With the default (only the primary key)
-- "before" is null on UPDATE, and BorrowStatsMain could not see that returned_at was NULL before.
ALTER TABLE books      REPLICA IDENTITY FULL;
ALTER TABLE borrowings REPLICA IDENTITY FULL;

-- The library's two actions. Each one changes BOTH tables in ONE transaction,
-- so Debezium sends 2 events with the same transaction id (txId).

-- Borrow a book: new row in borrowings + books.borrowed = TRUE.
CREATE FUNCTION borrow_book(p_isbn VARCHAR, p_borrower VARCHAR) RETURNS TEXT AS $$
BEGIN
    UPDATE books SET borrowed = TRUE WHERE isbn = p_isbn AND NOT borrowed;
    IF NOT FOUND THEN
        IF EXISTS (SELECT 1 FROM books WHERE isbn = p_isbn) THEN
            RAISE EXCEPTION 'ALREADY_BORROWED: %', p_isbn;
        END IF;
        RAISE EXCEPTION 'NOT_FOUND: %', p_isbn;
    END IF;
    INSERT INTO borrowings (isbn, borrower, borrowed_at) VALUES (p_isbn, p_borrower, now());
    RETURN 'BORROWED ' || p_isbn || ' by ' || p_borrower;
END;
$$ LANGUAGE plpgsql;

-- Return a book: set returned_at of the open borrowing + books.borrowed = FALSE.
CREATE FUNCTION return_book(p_isbn VARCHAR) RETURNS TEXT AS $$
BEGIN
    UPDATE borrowings SET returned_at = now() WHERE isbn = p_isbn AND returned_at IS NULL;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'NOT_BORROWED: %', p_isbn;
    END IF;
    UPDATE books SET borrowed = FALSE WHERE isbn = p_isbn;
    RETURN 'RETURNED ' || p_isbn;
END;
$$ LANGUAGE plpgsql;
