using Microsoft.EntityFrameworkCore;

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
/// Book store in PostgreSQL with EF Core (exercise 04/ex1). Same public methods and exceptions as the
/// in-memory version (now async), so the endpoints only change from Borrow(...) to await BorrowAsync(...).
///
/// Scoped service: one instance (and one DbContext) per HTTP request. SaveChangesAsync = one transaction.
///
/// NOTE ex1: Borrow/Return/AddBook do "read -> check -> write". Two parallel requests can both pass the
/// check (try: docker compose run --rm race). Exercise 04/ex2 fixes this.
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

    /// <summary>Adds a new, not borrowed book.</summary>
    public async Task<Book> AddBookAsync(string isbn, string title, CancellationToken ct = default)
    {
        if (await db.Books.AnyAsync(b => b.Isbn == isbn, ct))                     // read + check ...
        {
            var existing = await db.Books.AsNoTracking().FirstAsync(b => b.Isbn == isbn, ct);
            throw new BookAlreadyExistsException($"Book {isbn} exists already ({existing.Title})");
        }
        var entity = new BookEntity { Isbn = isbn, Title = title };
        db.Books.Add(entity);
        await db.SaveChangesAsync(ct);                                              // ... write: INSERT
        log.LogInformation("Added: {Isbn} - {Title}", isbn, title);
        return entity.ToBook();
    }

    /// <summary>Borrows a book and returns the updated book.</summary>
    public async Task<Book> BorrowAsync(string isbn, CancellationToken ct = default)
    {
        var entity = await db.Books.FirstOrDefaultAsync(b => b.Isbn == isbn, ct)   // read (tracked)
                     ?? throw new BookNotFoundException($"No book with ISBN {isbn}");
        if (entity.Borrowed)                                                        // check
        {
            throw new BookAlreadyBorrowedException($"Book {isbn} ({entity.Title}) is already borrowed");
        }
        entity.Borrowed = true;
        await db.SaveChangesAsync(ct);                                              // write: UPDATE (change tracking)
        log.LogInformation("Borrowed: {Isbn} - {Title}", isbn, entity.Title);
        return entity.ToBook();
    }

    /// <summary>Returns a borrowed book and gives back the updated book.</summary>
    public async Task<Book> ReturnAsync(string isbn, CancellationToken ct = default)
    {
        var entity = await db.Books.FirstOrDefaultAsync(b => b.Isbn == isbn, ct)
                     ?? throw new BookNotFoundException($"No book with ISBN {isbn}");
        if (!entity.Borrowed)
        {
            throw new BookNotBorrowedException($"Book {isbn} ({entity.Title}) is not borrowed");
        }
        entity.Borrowed = false;
        await db.SaveChangesAsync(ct);
        log.LogInformation("Returned: {Isbn} - {Title}", isbn, entity.Title);
        return entity.ToBook();
    }
}
