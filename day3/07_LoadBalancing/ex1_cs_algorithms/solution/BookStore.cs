using System.Collections.Concurrent;

namespace Library;

/// <summary>Unknown ISBN -> HTTP 404.</summary>
public sealed class BookNotFoundException(string message) : Exception(message);

/// <summary>Book already borrowed -> HTTP 409.</summary>
public sealed class BookAlreadyBorrowedException(string message) : Exception(message);

/// <summary>
/// In-memory book store (same 5 books as the gRPC example).
/// One instance for the whole application (singleton). State is lost when the server stops.
/// </summary>
public sealed class BookStore
{
    /// <summary>In-memory "dictionary": ISBN -> book.</summary>
    private readonly ConcurrentDictionary<string, Book> _books = new();
    private readonly ILogger<BookStore> _log;

    public BookStore(ILogger<BookStore> log)
    {
        _log = log;
        Add("978-0132350884", "Clean Code");
        Add("978-0201633610", "Design Patterns");
        Add("978-0134685991", "Effective Java");
        Add("978-1617294945", "Spring in Action");
        Add("978-0596007126", "Head First Design Patterns");
    }

    private void Add(string isbn, string title) => _books[isbn] = new Book(isbn, title, false);

    /// <summary>All books, sorted by ISBN.</summary>
    public IReadOnlyList<Book> List() =>
        _books.Values.OrderBy(b => b.Isbn, StringComparer.Ordinal).ToList();

    /// <summary>Borrows a book and returns the updated book.</summary>
    /// <exception cref="BookNotFoundException">unknown ISBN</exception>
    /// <exception cref="BookAlreadyBorrowedException">the book is already borrowed</exception>
    public Book Borrow(string isbn)
    {
        if (!_books.TryGetValue(isbn, out var current))
        {
            throw new BookNotFoundException($"No book with ISBN {isbn}");
        }

        var borrowed = current with { Borrowed = true };

        // Atomic check-and-set: only succeeds if the book is still the same (not borrowed).
        // This also protects against two clients borrowing the same book at the same time.
        if (current.Borrowed || !_books.TryUpdate(isbn, borrowed, current))
        {
            throw new BookAlreadyBorrowedException($"Book {isbn} ({current.Title}) is already borrowed");
        }

        _log.LogInformation("Borrowed: {Isbn} - {Title}", isbn, current.Title);
        return borrowed;
    }
}
