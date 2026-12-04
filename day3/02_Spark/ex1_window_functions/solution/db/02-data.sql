-- Same 5 books as the REST, gRPC and Kafka examples.
-- borrowed = TRUE exactly for the books with an open borrowing below.
INSERT INTO books (isbn, title, borrowed) VALUES
    ('978-0132350884', 'Clean Code',                 TRUE),
    ('978-0201633610', 'Design Patterns',            FALSE),
    ('978-0134685991', 'Effective Java',             TRUE),
    ('978-1617294945', 'Spring in Action',           FALSE),
    ('978-0596007126', 'Head First Design Patterns', TRUE);

-- Borrowing history. Spring in Action was never borrowed.
INSERT INTO borrowings (isbn, borrower, borrowed_at, returned_at) VALUES
    ('978-0132350884', 'anna',  '2026-09-01 10:00', '2026-09-15 16:00'),
    ('978-0132350884', 'piotr', '2026-10-01 09:30', '2026-10-20 12:00'),
    ('978-0132350884', 'marek', '2026-11-10 14:00', NULL),
    ('978-0134685991', 'anna',  '2026-09-05 11:00', '2026-09-25 10:00'),
    ('978-0134685991', 'kasia', '2026-11-02 08:45', NULL),
    ('978-0201633610', 'piotr', '2026-09-10 13:00', '2026-10-01 09:00'),
    ('978-0201633610', 'anna',  '2026-10-05 15:30', '2026-10-30 17:00'),
    ('978-0201633610', 'marek', '2026-11-01 10:15', '2026-11-20 11:00'),
    ('978-0596007126', 'kasia', '2026-10-12 12:00', '2026-11-05 18:00'),
    ('978-0596007126', 'anna',  '2026-11-15 09:00', NULL);
