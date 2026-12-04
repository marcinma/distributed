namespace Library;

/// <summary>A book in the library (same fields as in the REST, gRPC and Kafka examples).</summary>
public sealed record Book(string Isbn, string Title, bool Borrowed);

/// <summary>
/// Example 1: list all books.
/// Table books (PostgreSQL) -> DuckDB query -> typed C# objects (Book) -> print.
/// </summary>
public static class ListBooks
{
    public static void Run()
    {
        using var db = Db.Open();

        Console.WriteLine("== Schema (read from PostgreSQL by the postgres extension)");
        Db.Show(db, "DESCRIBE books");

        Console.WriteLine("== Books, as a table");
        Db.Show(db, "SELECT * FROM books ORDER BY isbn");

        // Rows -> typed objects: columns are read by name
        Console.WriteLine("== Books, as C# objects");
        var books = Db.Query(db, "SELECT isbn, title, borrowed FROM books ORDER BY isbn",
            r => new Book(r.GetString(r.GetOrdinal("isbn")), r.GetString(r.GetOrdinal("title")),
                r.GetBoolean(r.GetOrdinal("borrowed"))));
        books.ForEach(Console.WriteLine);

        Console.WriteLine($"{books.Count} books, {books.Count(b => b.Borrowed)} borrowed");
    }
}
