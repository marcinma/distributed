using Library;

// Library batch analytics with DuckDB. One program, several commands (docker-compose.yml passes the command):
//
//   dotnet out/Library.dll list-books       example 1: list all books
//   dotnet out/Library.dll count-borrowed   example 2: count borrowed books (SQL + LINQ)
//   dotnet out/Library.dll loan-windows     exercise 02/ex1: window functions
//
// Environment: PG_CONNECTION (libpq string of the library database), REPORT_DATE (default 2026-11-30).

var command = args.Length > 0 ? args[0] : "";
switch (command)
{
    case "list-books":
        ListBooks.Run();
        break;
    case "count-borrowed":
        CountBorrowed.Run();
        break;
    case "loan-windows":
        LoanWindows.Run();
        break;
    default:
        Console.Error.WriteLine("Usage: Library <list-books | count-borrowed | loan-windows>");
        return 1;
}
return 0;
