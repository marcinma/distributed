# 04_Resilience / ex1 (C#) – Move the books from memory to PostgreSQL with EF Core

**Goal:** the C# version of `../ex1_postgres_store`. The C# library loses all borrows on every restart, because
the books are in a `ConcurrentDictionary`. Store them in PostgreSQL with **EF Core** instead.
**State must survive a crash or a restart.** The REST API does not change – only `BookStore` does.

Start from your 03/ex2 (C#) result or `../../03_REST/ex2_cs_add_book/solution`.



## Small example

```csharp
[Table("members")]
public sealed class MemberEntity
{
    [Key, Column("member_id")] public required string MemberId { get; set; }
    [Column("email")] public string? Email { get; set; }
}

public sealed class LibraryDbContext(DbContextOptions<LibraryDbContext> options) : DbContext(options)
{
    public DbSet<MemberEntity> Members => Set<MemberEntity>();
}

builder.Services.AddDbContext<LibraryDbContext>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Library")));

public async Task ChangeEmailAsync(string id, string email)
{
    var m = await db.Members.FirstAsync(x => x.MemberId == id);   // tracked entity
    m.Email = email;                                               // no "save(m)" needed ...
    await db.SaveChangesAsync();                                   // ... UPDATE members SET email = ... (one transaction)
}
```

`docker-compose.yml` (same PostgreSQL service as in Java):

```yaml
  postgres:
    image: postgres:17
    environment: { POSTGRES_DB: library, POSTGRES_USER: library, POSTGRES_PASSWORD: library }
    volumes: [ "library-pgdata:/var/lib/postgresql/data" ]
    healthcheck: { test: ["CMD", "pg_isready", "-U", "library", "-d", "library"], interval: 2s, timeout: 2s, retries: 30 }
```

## Task

1. Add the package `Npgsql.EntityFrameworkCore.PostgreSQL` to `Library.Api.csproj`.
2. `BookEntity` (table `books`: `isbn` key, `title`, `borrowed`) with `ToBook()` – the API keeps returning
   the record `Book`, so the JSON does not change.
3. `LibraryDbContext` with `DbSet<BookEntity> Books` and a seed method for the 5 books (only when the table is empty).
4. Rewrite `BookStore` with EF Core. **Keep all methods and exceptions** (now async: `ListAsync`, `FindAsync`,
   `AddBookAsync`, `BorrowAsync`, `ReturnAsync`). Register it as **scoped**.
5. `Program.cs`: `AddDbContext` with `UseNpgsql` + `UseAsyncSeeding`, call `EnsureCreatedAsync()` at start-up,
   make the endpoints `async`. `BooksCircuit` (singleton) can no longer hold a `BookStore` – pass the store of
   the request into `ListAsync`.
6. `appsettings.json`: connection string `Library` for `localhost`. Compose: `postgres` service, named volume,
   `ConnectionStrings__Library` with `Host=postgres` for the server.

### Migrations (optional)

`EnsureCreated` creates the schema once and can never change it. Real projects use EF Core migrations
(the C# version of Flyway):

```bash
docker run --rm -it -v "$PWD:/src" -w /src mcr.microsoft.com/dotnet/sdk:10.0 bash
dotnet tool install --global dotnet-ef && export PATH="$PATH:/root/.dotnet/tools"
dotnet add Library.Api package Microsoft.EntityFrameworkCore.Design
dotnet ef migrations add CreateBooks --project Library.Api      # -> Library.Api/Migrations/*.cs (commit them!)
```

Then replace `EnsureCreatedAsync()` with `Database.MigrateAsync()`. EF Core stores the applied migrations in the
table `__EFMigrationsHistory` (Flyway: `flyway_schema_history`).

### Test

```bash
docker compose run --rm build
docker compose up -d library-server --wait
docker compose restart library-server                        # wait until "healthy": docker compose ps
curl -s http://localhost:8080/books                          # Effective Java is still borrowed
docker compose exec postgres psql -U library -c "select * from books order by isbn"
docker compose run --rm race                                 # more than one 200? -> ex2
docker compose down                                          # data stays in the volume
docker compose down -v                                       # removes the data, too
```

### Questions

- The endpoints changed only from `Borrow(...)` to `await BorrowAsync(...)`. Which design decision made that possible?
- Why is `BookStore` now scoped and not a singleton? What would go wrong with a singleton `DbContext`?
- `EnsureCreated` vs. migrations: what happens when you add a column to `BookEntity` and the database already exists?
- Run `race`. Why can more than one request get `200`?

## Solution

`solution/` – complete project (copy of `../../03_REST/ex2_cs_add_book/solution` plus the changes in `solution/README.md`).
