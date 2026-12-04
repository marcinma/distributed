-- Library tables. The postgres container runs db/*.sql once, in name order,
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
