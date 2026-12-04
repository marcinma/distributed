-- Exercise 05/ex1: a new table that Debezium also captures.
-- Runs after 01-schema.sql and 02-data.sql (name order), on the first start with an empty database.
CREATE TABLE members (
    member_id VARCHAR(100) PRIMARY KEY,          -- same names as borrowings.borrower
    name      VARCHAR(255) NOT NULL,
    email     VARCHAR(255),
    max_loans INTEGER      NOT NULL DEFAULT 2
);

-- Whole old row in "before" on UPDATE / DELETE (same reason as for books and borrowings)
ALTER TABLE members REPLICA IDENTITY FULL;

INSERT INTO members (member_id, name, email, max_loans) VALUES
    ('anna',  'Anna Nowak',        'anna@example.com',  3),
    ('kasia', 'Katarzyna Wisniewska', 'kasia@example.com', 2),
    ('marek', 'Marek Lewandowski', 'marek@example.com', 2),
    ('piotr', 'Piotr Kowalski',    'piotr@example.com', 2);
