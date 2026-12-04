namespace Library;

/// <summary>
/// Exercise 02/ex1: window functions. A window function computes a value for EVERY row from a group of rows
/// (the window) - unlike GROUP BY, the rows stay.
///   1. RANK / DENSE_RANK / ROW_NUMBER: books by number of loans (ties!)
///   2. AVG OVER (PARTITION BY): each loan compared with the average loan of its book
///   3. LAG: days a book stayed on the shelf between two loans
///   4. Running total: days per borrower, loan by loan
///   5. Latest borrower per book (row number 1 per book) - with LINQ instead of SQL
/// </summary>
public static class LoanWindows
{
    private sealed record Loan(string Isbn, string Title, string Borrower, DateTime BorrowedAt, DateTime? ReturnedAt,
        long Days);

    public static void Run()
    {
        using var db = Db.Open();
        Loans.Register(db);

        Console.WriteLine("== 1. Books ranked by loans: RANK leaves gaps after ties, DENSE_RANK does not");
        Db.Show(db, """
            SELECT b.title, COUNT(br.id) AS loans,
                   RANK()       OVER (ORDER BY COUNT(br.id) DESC)         AS rnk,
                   DENSE_RANK() OVER (ORDER BY COUNT(br.id) DESC)         AS dense_rnk,
                   ROW_NUMBER() OVER (ORDER BY COUNT(br.id) DESC, b.isbn) AS row_num
            FROM books b
            LEFT JOIN borrowings br ON br.isbn = b.isbn
            GROUP BY b.isbn, b.title
            ORDER BY loans DESC, b.isbn
            """);

        Console.WriteLine($"== 2. Every loan vs. the average loan of the same book (report date {Loans.ReportDate})");
        Db.Show(db, """
            SELECT title, borrower, CAST(borrowed_at AS DATE) AS borrowed, days,
                   ROUND(AVG(days) OVER (PARTITION BY isbn), 1)        AS book_avg_days,
                   days - ROUND(AVG(days) OVER (PARTITION BY isbn), 1) AS diff
            FROM loans
            ORDER BY title, borrowed_at
            """);

        Console.WriteLine("== 3. LAG: days on the shelf since the previous return of the same book");
        Db.Show(db, """
            SELECT title, borrower, CAST(borrowed_at AS DATE) AS borrowed,
                   CAST(LAG(returned_at) OVER (PARTITION BY isbn ORDER BY borrowed_at) AS DATE) AS previous_return,
                   date_diff('day',
                             CAST(LAG(returned_at) OVER (PARTITION BY isbn ORDER BY borrowed_at) AS DATE),
                             CAST(borrowed_at AS DATE)) AS idle_days
            FROM loans
            ORDER BY title, borrowed_at
            """);

        Console.WriteLine("== 4. Running total of loan days per borrower");
        Db.Show(db, """
            SELECT borrower, CAST(borrowed_at AS DATE) AS borrowed, title, days,
                   SUM(days) OVER (PARTITION BY borrower ORDER BY borrowed_at
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_days
            FROM loans
            ORDER BY borrower, borrowed_at
            """);

        Console.WriteLine("== 5. LINQ: latest borrower per book + average days of the book");
        var loans = Db.Query(db, "SELECT isbn, title, borrower, borrowed_at, returned_at, days FROM loans",
            r => new Loan(r.GetString(0), r.GetString(1), r.GetString(2), r.GetDateTime(3),
                r.IsDBNull(4) ? null : r.GetDateTime(4), r.GetInt64(5)));
        // GroupBy = PARTITION BY isbn; OrderByDescending(...).First() = ROW_NUMBER() ... = 1
        var latest = loans
            .GroupBy(l => l.Isbn)
            .Select(book =>
            {
                var last = book.OrderByDescending(l => l.BorrowedAt).First();
                var avgDays = Math.Round(book.Average(l => l.Days), 1);
                return new object?[] { last.Title, last.Borrower, last.BorrowedAt, last.ReturnedAt, avgDays };
            })
            .OrderBy(row => (string)row[0]!)
            .ToList();
        Db.PrintTable(["title", "borrower", "borrowed_at", "returned_at", "book_avg_days"], latest);
    }
}
