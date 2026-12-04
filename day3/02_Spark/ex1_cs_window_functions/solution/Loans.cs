using DuckDB.NET.Data;

namespace Library;

/// <summary>
/// Shared view for the exercises: "loans" = borrowings + title + duration in days.
///
/// Open loans (returned_at IS NULL) are counted until REPORT_DATE (env, default 2026-11-30), not until "now",
/// so the results are the same on every run.
/// </summary>
public static class Loans
{
    public static readonly string ReportDate = Db.Env("REPORT_DATE", "2026-11-30");

    /// <summary>Creates the view loans (books and borrowings come from <see cref="Db.Open"/>).</summary>
    public static void Register(DuckDBConnection connection)
    {
        if (!DateOnly.TryParseExact(ReportDate, "yyyy-MM-dd", out _))
        {
            throw new ArgumentException($"REPORT_DATE must be yyyy-MM-dd, got '{ReportDate}'");
        }
        // date_diff('day', start, end): number of day boundaries between the two dates
        Db.Execute(connection, $"""
            CREATE VIEW loans AS
            SELECT br.id, br.isbn, b.title, br.borrower, br.borrowed_at, br.returned_at,
                   date_diff('day', CAST(br.borrowed_at AS DATE),
                                    CAST(COALESCE(br.returned_at, TIMESTAMP '{ReportDate} 00:00:00') AS DATE)) AS days
            FROM borrowings br
            JOIN books b ON b.isbn = br.isbn
            """);
    }
}
