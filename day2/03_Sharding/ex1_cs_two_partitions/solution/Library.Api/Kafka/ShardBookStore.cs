using System.Collections.Concurrent;

namespace Library.Api.Kafka;

/// <summary>
/// Day 2 / 03 (sharding): the IN-MEMORY book state of this instance's shard - the same idea as the Java
/// library-service. Each instance has its own copy; Kafka sends all requests for one ISBN to the same partition and so
/// to the same instance, which keeps its copy correct WITHOUT a shared database.
///
/// The Kafka processors use this store; the REST API keeps using PostgreSQL (BookStore) - they are separate here on
/// purpose, so you can see what sharding by partition does with local state.
/// </summary>
public sealed class ShardBookStore
{
    private readonly ConcurrentDictionary<string, Book> _books = new();
    private readonly ILogger<ShardBookStore> _log;

    public ShardBookStore(ILogger<ShardBookStore> log)
    {
        _log = log;
        foreach (var (isbn, title) in new[]
                 {
                     ("978-0132350884", "Clean Code"), ("978-0201633610", "Design Patterns"),
                     ("978-0134685991", "Effective Java"), ("978-1617294945", "Spring in Action"),
                     ("978-0596007126", "Head First Design Patterns")
                 })
        {
            _books[isbn] = new Book(isbn, title, false);
        }
    }

    public List<Book> List() => _books.Values.OrderBy(b => b.Isbn, StringComparer.Ordinal).ToList();

    /// <exception cref="BookNotFoundException">unknown ISBN</exception>
    /// <exception cref="BookAlreadyBorrowedException">already borrowed</exception>
    public Book Borrow(string isbn)
    {
        if (!_books.TryGetValue(isbn, out var current))
        {
            throw new BookNotFoundException($"No book with ISBN {isbn}");
        }
        var borrowed = current with { Borrowed = true };
        if (current.Borrowed || !_books.TryUpdate(isbn, borrowed, current))
        {
            throw new BookAlreadyBorrowedException($"Book {isbn} ({current.Title}) is already borrowed");
        }
        _log.LogInformation("Borrowed (shard): {Isbn} - {Title}", isbn, current.Title);
        return borrowed;
    }

    /// <exception cref="BookNotFoundException">unknown ISBN</exception>
    /// <exception cref="BookNotBorrowedException">not borrowed</exception>
    public Book Return(string isbn)
    {
        if (!_books.TryGetValue(isbn, out var current))
        {
            throw new BookNotFoundException($"No book with ISBN {isbn}");
        }
        var returned = current with { Borrowed = false };
        if (!current.Borrowed || !_books.TryUpdate(isbn, returned, current))
        {
            throw new BookNotBorrowedException($"Book {isbn} ({current.Title}) is not borrowed");
        }
        _log.LogInformation("Returned (shard): {Isbn} - {Title}", isbn, current.Title);
        return returned;
    }
}
