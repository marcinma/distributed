using Microsoft.EntityFrameworkCore;

namespace Library.Api;

/// <summary>EF Core context of the library database (exercise 04/ex1).</summary>
public sealed class LibraryDbContext(DbContextOptions<LibraryDbContext> options) : DbContext(options)
{
    public DbSet<BookEntity> Books => Set<BookEntity>();

    /// <summary>Day 2 / 01 ex1: answers already given, per request id (idempotent consumer).</summary>
    public DbSet<ProcessedRequestEntity> ProcessedRequests => Set<ProcessedRequestEntity>();

    /// <summary>The same 5 books as the in-memory store. Inserted once, when the table is empty.</summary>
    public static readonly BookEntity[] InitialBooks =
    [
        new() { Isbn = "978-0132350884", Title = "Clean Code" },
        new() { Isbn = "978-0201633610", Title = "Design Patterns" },
        new() { Isbn = "978-0134685991", Title = "Effective Java" },
        new() { Isbn = "978-1617294945", Title = "Spring in Action" },
        new() { Isbn = "978-0596007126", Title = "Head First Design Patterns" }
    ];

    /// <summary>Used by UseAsyncSeeding in Program.cs: runs after EnsureCreatedAsync / MigrateAsync.</summary>
    public static async Task SeedAsync(DbContext context, CancellationToken ct)
    {
        var books = context.Set<BookEntity>();
        if (!await books.AnyAsync(ct))
        {
            // New objects: the static array must not be tracked by two contexts
            books.AddRange(InitialBooks.Select(b => new BookEntity { Isbn = b.Isbn, Title = b.Title }));
            await context.SaveChangesAsync(ct);
        }
    }
}
