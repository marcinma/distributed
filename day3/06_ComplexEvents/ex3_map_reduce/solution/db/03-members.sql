-- Members (used from exercise 04/ex2 on). Runs after 01-schema.sql and 02-data.sql, on the first start.
CREATE TABLE members (
    member_id VARCHAR(100) PRIMARY KEY,          -- same names as borrowings.borrower
    name      VARCHAR(255) NOT NULL,
    max_loans INTEGER      NOT NULL DEFAULT 2
);
ALTER TABLE members REPLICA IDENTITY FULL;

INSERT INTO members (member_id, name, max_loans) VALUES
    ('anna',  'Anna Nowak',           3),
    ('kasia', 'Katarzyna Wisniewska', 2),
    ('marek', 'Marek Lewandowski',    2),
    ('piotr', 'Piotr Kowalski',       2),
    ('ola',   'Ola Zielinska',        2);
