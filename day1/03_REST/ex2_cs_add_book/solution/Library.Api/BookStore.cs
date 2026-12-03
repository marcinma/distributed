using System.Collections.Concurrent;

namespace Library.Api;

/// <summary>Unknown ISBN -> HTTP 404.</summary>
public sealed class BookNotFoundException(string message) : Exception(message);

/// <summary>Book already borrowed -> HTTP 409.</summary>
public sealed class BookAlreadyBorrowedException(string message) : Exception(message);

/// <summary>Book is not borrowed, so it cannot be returned -> HTTP 409.</summary>
public sealed class BookNotBorrowedException(string message) : Exception(message);

/// <summary>A book with this ISBN exists already -> HTTP 409 (exercise 03/ex2).</summary>
public sealed class BookAlreadyExistsException(string message) : Exception(message);

/// <summary>
/// In-memory book store (same 5 books as the gRPC example). Registered as a singleton:
/// one instance for the whole application. State is lost when the server stops.
/// </summary>
public sealed class BookStore
{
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

    /// <summary>One book, or null for an unknown ISBN (exercise 03/ex2).</summary>
    public Book? Find(string isbn) => _books.TryGetValue(isbn, out var book) ? book : null;

    /// <summary>Adds a new, not borrowed book (exercise 03/ex2).</summary>
    /// <exception cref="BookAlreadyExistsException">a book with this ISBN exists already</exception>
    public Book AddBook(string isbn, string title)
    {
        var created = new Book(isbn, title, false);
        // Atomic: only one of two parallel calls with the same ISBN can add the book (like putIfAbsent).
        if (!_books.TryAdd(isbn, created))
        {
            var existing = _books[isbn];
            throw new BookAlreadyExistsException($"Book {isbn} exists already ({existing.Title})");
        }
        _log.LogInformation("Added: {Isbn} - {Title}", isbn, title);
        return created;
    }

    /// <summary>All books, sorted by ISBN.</summary>
    public List<Book> List() => _books.Values.OrderBy(b => b.Isbn, StringComparer.Ordinal).ToList();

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

        // Atomic check-and-set: only succeeds if the value is still "current" (not borrowed).
        // Same idea as ConcurrentHashMap.replace(key, old, new) in Java.
        if (current.Borrowed || !_books.TryUpdate(isbn, borrowed, current))
        {
            throw new BookAlreadyBorrowedException($"Book {isbn} ({current.Title}) is already borrowed");
        }

        _log.LogInformation("Borrowed: {Isbn} - {Title}", isbn, current.Title);
        return borrowed;
    }

    /// <summary>Returns a borrowed book and gives back the updated book.</summary>
    /// <exception cref="BookNotFoundException">unknown ISBN</exception>
    /// <exception cref="BookNotBorrowedException">the book is not borrowed</exception>
    public Book Return(string isbn)
    {
        if (!_books.TryGetValue(isbn, out var current))
        {
            throw new BookNotFoundException($"No book with ISBN {isbn}");
        }

        var returned = current with { Borrowed = false };

        // Same atomic check-and-set as in Borrow(), the other way round.
        if (!current.Borrowed || !_books.TryUpdate(isbn, returned, current))
        {
            throw new BookNotBorrowedException($"Book {isbn} ({current.Title}) is not borrowed");
        }

        _log.LogInformation("Returned: {Isbn} - {Title}", isbn, current.Title);
        return returned;
    }
}
