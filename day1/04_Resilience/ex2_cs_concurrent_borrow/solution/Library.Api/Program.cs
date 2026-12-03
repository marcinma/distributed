using System.Security.Cryptography;
using System.Text;
using Library.Api;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.EntityFrameworkCore;

// Library REST service - C# twin of the Java (Quarkus) REST example, ASP.NET Core minimal API.
// Since exercise 04/ex1 the books are stored in PostgreSQL (EF Core + Npgsql).
//
//   GET  /books                 -> all books
//   GET  /books/{isbn}          -> 200 + book, 404
//   POST /books                 -> 201 + Location + book, 400 invalid body, 409 exists
//   PUT  /books/{isbn}/borrow   -> 200 + book, 404 unknown ISBN, 409 already borrowed
//   PUT  /books/{isbn}/return   -> 200 + book, 404 unknown ISBN, 409 not borrowed
//   GET  /books_etag            -> list with ETag, randomly 304 Not Modified
//   GET  /books_circuit         -> list behind a circuit breaker + fallback (Polly)
//   OpenAPI: /openapi/v1.json, Swagger UI: /swagger

var builder = WebApplication.CreateBuilder(args);

// Exercise 04/ex1: PostgreSQL. Connection string "Library" from appsettings.json;
// Docker Compose overrides it with the environment variable ConnectionStrings__Library.
builder.Services.AddDbContext<LibraryDbContext>(options => options
    .UseNpgsql(builder.Configuration.GetConnectionString("Library"))
    .UseAsyncSeeding((context, _, ct) => LibraryDbContext.SeedAsync(context, ct)));

builder.Services.AddScoped<BookStore>();          // one per request, like the DbContext it uses
builder.Services.AddSingleton<BooksCircuit>();
builder.Services.AddValidation();
builder.Services.AddOpenApi(options =>
{
    options.AddDocumentTransformer((document, _, _) =>
    {
        document.Info.Title = "Library REST API";
        document.Info.Version = "1.0";
        document.Info.Description = "Same library as the gRPC example: list, add, borrow and return books by ISBN.";
        return Task.CompletedTask;
    });
});

var app = builder.Build();

// Exercise 04/ex1: create the table (if missing) and insert the 5 books (if the table is empty).
// EnsureCreated is the simplest start; real projects use EF Core migrations (see README).
using (var scope = app.Services.CreateScope())
{
    await scope.ServiceProvider.GetRequiredService<LibraryDbContext>().Database.EnsureCreatedAsync();
}

app.MapOpenApi();                                  // /openapi/v1.json
app.UseSwaggerUI(options =>                        // /swagger (also in production - workshop only)
{
    options.SwaggerEndpoint("/openapi/v1.json", "Library REST API");
    options.RoutePrefix = "swagger";
});

app.MapGet("/books", async (BookStore store, CancellationToken ct) => TypedResults.Ok(await store.ListAsync(ct)))
    .WithTags("Library")
    .WithSummary("List all books")
    .WithDescription("Returns all books with their current borrow state.");

app.MapGet("/books/{isbn}",
        async Task<Results<Ok<Book>, NotFound<ErrorMessage>>> (string isbn, BookStore store, CancellationToken ct) =>
            await store.FindAsync(isbn, ct) is { } book
                ? TypedResults.Ok(book)
                : TypedResults.NotFound(new ErrorMessage($"No book with ISBN {isbn}")))
    .WithTags("Library")
    .WithName("GetBook")
    .WithSummary("Get one book");

// The body is validated by AddValidation() before this code runs.
app.MapPost("/books",
        async Task<Results<Created<Book>, Conflict<ErrorMessage>>> (NewBook newBook, BookStore store, CancellationToken ct) =>
        {
            try
            {
                var created = await store.AddBookAsync(newBook.Isbn!, newBook.Title!, ct);
                return TypedResults.Created($"/books/{created.Isbn}", created);     // 201 + Location header
            }
            catch (BookAlreadyExistsException e)
            {
                return TypedResults.Conflict(new ErrorMessage(e.Message));
            }
        })
    .ProducesValidationProblem()
    .WithTags("Library")
    .WithSummary("Add a book")
    .WithDescription("Adds a new, not borrowed book. The Location header points to GET /books/{isbn}. "
                     + "400 = invalid body, 409 = a book with this ISBN exists already.");

app.MapPut("/books/{isbn}/borrow",
        async Task<Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>>> (string isbn, BookStore store, CancellationToken ct) =>
        {
            try
            {
                return TypedResults.Ok(await store.BorrowAsync(isbn, ct));
            }
            catch (BookNotFoundException e)
            {
                return TypedResults.NotFound(new ErrorMessage(e.Message));
            }
            catch (BookAlreadyBorrowedException e)
            {
                return TypedResults.Conflict(new ErrorMessage(e.Message));
            }
        })
    .WithTags("Library")
    .WithSummary("Borrow a book")
    .WithDescription("Borrows the book with the given ISBN and returns the updated book. 409 = already borrowed.");

app.MapPut("/books/{isbn}/return",
        async Task<Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>>> (string isbn, BookStore store, CancellationToken ct) =>
        {
            try
            {
                return TypedResults.Ok(await store.ReturnAsync(isbn, ct));
            }
            catch (BookNotFoundException e)
            {
                return TypedResults.NotFound(new ErrorMessage(e.Message));
            }
            catch (BookNotBorrowedException e)
            {
                return TypedResults.Conflict(new ErrorMessage(e.Message));
            }
        })
    .WithTags("Library")
    .WithSummary("Return a book")
    .WithDescription("Returns the borrowed book with the given ISBN and returns the updated book. 409 = not borrowed.");

app.MapGet("/books_etag",
        async Task<Results<Ok<List<Book>>, StatusCodeHttpResult>> (BookStore store, HttpResponse response, CancellationToken ct) =>
        {
            var list = await store.ListAsync(ct);

            // The tag changes when the list changes. Not string.GetHashCode(): different in every .NET process.
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(
                string.Join('|', list.Select(b => $"{b.Isbn};{b.Title};{b.Borrowed}"))));
            response.Headers.ETag = $"\"{Convert.ToHexStringLower(hash, 0, 8)}\"";

            return Random.Shared.Next(2) == 0
                ? TypedResults.StatusCode(StatusCodes.Status304NotModified)
                : TypedResults.Ok(list);
        })
    .WithTags("Library")
    .WithSummary("List all books with ETag (randomly 304)")
    .WithDescription("Same list as GET /books with an ETag header. About 50% of the calls return "
                     + "304 Not Modified with no body, whether or not the client sends If-None-Match.");

app.MapGet("/books_circuit",
        async (bool? fail, BooksCircuit circuit, BookStore store, HttpResponse response, CancellationToken ct) =>
        {
            var (list, fallback) = await circuit.ListAsync(fail, store, ct);
            response.Headers["X-Circuit-State"] = circuit.State;
            response.Headers["X-Fallback"] = fallback ? "true" : "false";
            return TypedResults.Ok(list);
        })
    .WithTags("Library")
    .WithSummary("List all books behind a circuit breaker")
    .WithDescription("?fail=true always fails, ?fail=false never, no parameter: about 50%. "
                     + "On an error or while the circuit is open the fallback returns the last good list "
                     + "with header X-Fallback: true. Header X-Circuit-State: CLOSED, OPEN or HALF_OPEN.");

app.Run();
