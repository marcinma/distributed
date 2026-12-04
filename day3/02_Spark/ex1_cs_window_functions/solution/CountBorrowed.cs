namespace Library;

/// <summary>
/// Example 2: count borrowed books.
///   1. SQL: how often each book was borrowed
///   2. SQL: borrowed right now (not returned)
///   3. SQL: borrowings per borrower
///   4. The same counts with LINQ (no SQL text) on rows read into C# objects
///   5. The same count, but PostgreSQL runs the SQL (DuckDB only gets the result)
/// In 1-3 DuckDB reads the tables and does the join/group/count itself.
/// </summary>
public static class CountBorrowed
{
    private sealed record Borrowing(long Id, string Isbn, string Borrower, DateTime BorrowedAt, DateTime? ReturnedAt);

    public static void Run()
    {
        using var db = Db.Open();

        Console.WriteLine("== 1. SQL: how often each book was borrowed");
        // LEFT JOIN + COUNT(br.id): books never borrowed are shown with 0
        Db.Show(db, """
            SELECT b.isbn, b.title, COUNT(br.id) AS times_borrowed
            FROM books b
            LEFT JOIN borrowings br ON br.isbn = b.isbn
            GROUP BY b.isbn, b.title
            ORDER BY times_borrowed DESC, b.isbn
            """);

        Console.WriteLine("== 2. SQL: borrowed right now (returned_at IS NULL)");
        Db.Show(db, """
            SELECT COUNT(*) AS borrowed_now
            FROM borrowings
            WHERE returned_at IS NULL
            """);
        Db.Show(db, """
            SELECT br.borrower, b.title, br.borrowed_at
            FROM borrowings br
            JOIN books b ON b.isbn = br.isbn
            WHERE br.returned_at IS NULL
            ORDER BY br.borrowed_at
            """);

        Console.WriteLine("== 3. SQL: borrowings per borrower");
        Db.Show(db, """
            SELECT borrower,
                   COUNT(*)                        AS total,
                   COUNT_IF(returned_at IS NULL)   AS not_returned
            FROM borrowings
            GROUP BY borrower
            ORDER BY total DESC, borrower
            """);

        Console.WriteLine("== 4. LINQ: same as 1 and 2, without SQL text");
        var books = Db.Query(db, "SELECT isbn, title, borrowed FROM books",
            r => new Book(r.GetString(0), r.GetString(1), r.GetBoolean(2)));
        var borrowings = Db.Query(db, "SELECT id, isbn, borrower, borrowed_at, returned_at FROM borrowings",
            r => new Borrowing(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetDateTime(3),
                r.IsDBNull(4) ? null : r.GetDateTime(4)));
        var timesBorrowed =
            from b in books
            join br in borrowings on b.Isbn equals br.Isbn into loans      // left join: group of matches
            orderby loans.Count() descending, b.Isbn
            select new object?[] { b.Isbn, b.Title, loans.Count() };
        Db.PrintTable(["isbn", "title", "times_borrowed"], timesBorrowed.ToList());
        Console.WriteLine($"Borrowed right now: {borrowings.Count(br => br.ReturnedAt is null)}");

        Console.WriteLine("== 5. SQL run by PostgreSQL (postgres_query), DuckDB gets 1 row");
        Db.Show(db, """
            SELECT * FROM postgres_query('pg', 'SELECT COUNT(*) AS borrowed_now FROM borrowings WHERE returned_at IS NULL')
            """);
    }
}
