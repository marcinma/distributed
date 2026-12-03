using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Library.Api;

/// <summary>Unknown ISBN -> HTTP 404.</summary>
public sealed class BookNotFoundException(string message) : Exception(message);

/// <summary>Book already borrowed -> HTTP 409.</summary>
public sealed class BookAlreadyBorrowedException(string message) : Exception(message);

/// <summary>Book is not borrowed, so it cannot be returned -> HTTP 409.</summary>
public sealed class BookNotBorrowedException(string message) : Exception(message);

/// <summary>A book with this ISBN exists already -> HTTP 409.</summary>
public sealed class BookAlreadyExistsException(string message) : Exception(message);

/// <summary>
/// Book store in PostgreSQL with EF Core. Scoped service: one instance (and one DbContext) per HTTP request.
///
/// Exercise 04/ex2: the DATABASE decides, not the C# code:
///   - borrow / return: check and change in ONE conditional UPDATE (ExecuteUpdateAsync)
///   - add: the primary key rejects the second INSERT of the same ISBN (unique violation 23505)
/// This is safe for parallel requests and for several server instances.
/// </summary>
public sealed class BookStore(LibraryDbContext db, ILogger<BookStore> log)
{
    /// <summary>All books, sorted by ISBN.</summary>
    public async Task<List<Book>> ListAsync(CancellationToken ct = default) =>
        await db.Books.AsNoTracking()
            .OrderBy(b => b.Isbn)
            .Select(b => new Book(b.Isbn, b.Title, b.Borrowed))
            .ToListAsync(ct);

    /// <summary>One book, or null for an unknown ISBN.</summary>
    public async Task<Book?> FindAsync(string isbn, CancellationToken ct = default) =>
        (await db.Books.AsNoTracking().FirstOrDefaultAsync(b => b.Isbn == isbn, ct))?.ToBook();

    /// <summary>Adds a new, not borrowed book. The primary key decides about duplicates.</summary>
    public async Task<Book> AddBookAsync(string isbn, string title, CancellationToken ct = default)
    {
        var entity = new BookEntity { Isbn = isbn, Title = title };
        db.Books.Add(entity);
        try
        {
            await db.SaveChangesAsync(ct);                                          // INSERT
        }
        catch (DbUpdateException e) when (e.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            // Two parallel POSTs: both pass any "exists?" check, only one INSERT can win.
            db.ChangeTracker.Clear();
            var existing = await FindAsync(isbn, ct);
            throw new BookAlreadyExistsException($"Book {isbn} exists already ({existing?.Title})");
        }
        log.LogInformation("Added: {Isbn} - {Title}", isbn, title);
        return entity.ToBook();
    }

    /// <summary>Borrows a book and returns the updated book.</summary>
    public async Task<Book> BorrowAsync(string isbn, CancellationToken ct = default)
    {
        // UPDATE books SET borrowed = true WHERE isbn = @isbn AND borrowed = false
        // The row lock + the WHERE condition make this atomic: of 20 parallel calls exactly one changes the row.
        var rows = await db.Books
            .Where(b => b.Isbn == isbn && !b.Borrowed)
            .ExecuteUpdateAsync(set => set.SetProperty(b => b.Borrowed, true), ct);

        var book = await FindAsync(isbn, ct)
                   ?? throw new BookNotFoundException($"No book with ISBN {isbn}");
        if (rows == 0)
        {
            throw new BookAlreadyBorrowedException($"Book {isbn} ({book.Title}) is already borrowed");
        }
        log.LogInformation("Borrowed: {Isbn} - {Title}", isbn, book.Title);
        return book;
    }

    /// <summary>Returns a borrowed book and gives back the updated book.</summary>
    public async Task<Book> ReturnAsync(string isbn, CancellationToken ct = default)
    {
        // UPDATE books SET borrowed = false WHERE isbn = @isbn AND borrowed = true
        var rows = await db.Books
            .Where(b => b.Isbn == isbn && b.Borrowed)
            .ExecuteUpdateAsync(set => set.SetProperty(b => b.Borrowed, false), ct);

        var book = await FindAsync(isbn, ct)
                   ?? throw new BookNotFoundException($"No book with ISBN {isbn}");
        if (rows == 0)
        {
            throw new BookNotBorrowedException($"Book {isbn} ({book.Title}) is not borrowed");
        }
        log.LogInformation("Returned: {Isbn} - {Title}", isbn, book.Title);
        return book;
    }
}
