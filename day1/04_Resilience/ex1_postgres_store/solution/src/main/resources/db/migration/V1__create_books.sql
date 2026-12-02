-- Flyway migration 1: table for the books + the same 5 books as the in-memory BookStore.
-- Runs once. Flyway stores the applied version in the table flyway_schema_history.

CREATE TABLE books (
    isbn     VARCHAR(20)  PRIMARY KEY,
    title    VARCHAR(200) NOT NULL,
    borrowed BOOLEAN      NOT NULL DEFAULT FALSE
);

INSERT INTO books (isbn, title) VALUES
    ('978-0132350884', 'Clean Code'),
    ('978-0201633610', 'Design Patterns'),
    ('978-0134685991', 'Effective Java'),
    ('978-1617294945', 'Spring in Action'),
    ('978-0596007126', 'Head First Design Patterns');
