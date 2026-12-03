using System.Security.Cryptography;
using System.Text;
using Library.Api;
using Microsoft.AspNetCore.Http.HttpResults;

// Library REST service - C# twin of the Java (Quarkus) REST example, ASP.NET Core minimal API.
//
//   GET  /books                 -> all books
//   PUT  /books/{isbn}/borrow   -> 200 + book, 404 unknown ISBN, 409 already borrowed
//   PUT  /books/{isbn}/return   -> 200 + book, 404 unknown ISBN, 409 not borrowed   (exercise 03/ex1)
//   GET  /books/{isbn}          -> 200 + book, 404                                   (exercise 03/ex2)
//   POST /books                 -> 201 + Location + book, 400 invalid body, 409 exists (exercise 03/ex2)
//   GET  /books_etag            -> list with ETag, randomly 304 Not Modified
//   GET  /books_circuit         -> list behind a circuit breaker + fallback (Polly)
//   OpenAPI: /openapi/v1.json, Swagger UI: /swagger

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<BookStore>();
builder.Services.AddSingleton<BooksCircuit>();
// Exercise 03/ex2: checks [Required], [RegularExpression], ... on endpoint parameters BEFORE the handler runs.
// A violation answers 400 with a ValidationProblem body (list of wrong fields).
builder.Services.AddValidation();
builder.Services.AddOpenApi(options =>
{
    options.AddDocumentTransformer((document, _, _) =>
    {
        document.Info.Title = "Library REST API";
        document.Info.Version = "1.0";
        document.Info.Description = "Same library as the gRPC example: list, borrow and return books by ISBN.";
        return Task.CompletedTask;
    });
});

var app = builder.Build();

app.MapOpenApi();                                  // /openapi/v1.json
app.UseSwaggerUI(options =>                        // /swagger (also in production - workshop only)
{
    options.SwaggerEndpoint("/openapi/v1.json", "Library REST API");
    options.RoutePrefix = "swagger";
});

app.MapGet("/books", (BookStore store) => TypedResults.Ok(store.List()))
    .WithTags("Library")
    .WithSummary("List all books")
    .WithDescription("Returns all books with their current borrow state.");

// Exercise 03/ex2
app.MapGet("/books/{isbn}",
        Results<Ok<Book>, NotFound<ErrorMessage>> (string isbn, BookStore store) =>
            store.Find(isbn) is { } book
                ? TypedResults.Ok(book)
                : TypedResults.NotFound(new ErrorMessage($"No book with ISBN {isbn}")))
    .WithTags("Library")
    .WithName("GetBook")
    .WithSummary("Get one book");

// Exercise 03/ex2. The body is validated by AddValidation() before this code runs.
app.MapPost("/books",
        Results<Created<Book>, Conflict<ErrorMessage>> (NewBook newBook, BookStore store) =>
        {
            try
            {
                var created = store.AddBook(newBook.Isbn!, newBook.Title!);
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

// Results<Ok<Book>, NotFound<...>, Conflict<...>>: the possible answers are part of the method type,
// so the OpenAPI document lists 200, 404 and 409 without extra attributes.
app.MapPut("/books/{isbn}/borrow",
        Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>> (string isbn, BookStore store) =>
        {
            try
            {
                return TypedResults.Ok(store.Borrow(isbn));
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

// Exercise 03/ex1
app.MapPut("/books/{isbn}/return",
        Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>> (string isbn, BookStore store) =>
        {
            try
            {
                return TypedResults.Ok(store.Return(isbn));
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
        Results<Ok<List<Book>>, StatusCodeHttpResult> (BookStore store, HttpResponse response) =>
        {
            var list = store.List();

            // The tag changes when the list changes (for example after a borrow).
            // Not string.GetHashCode(): in .NET it is different in every process.
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(
                string.Join('|', list.Select(b => $"{b.Isbn};{b.Title};{b.Borrowed}"))));
            response.Headers.ETag = $"\"{Convert.ToHexStringLower(hash, 0, 8)}\"";

            // About 50% of the calls answer 304, whether or not the client sends If-None-Match (demo!).
            return Random.Shared.Next(2) == 0
                ? TypedResults.StatusCode(StatusCodes.Status304NotModified)
                : TypedResults.Ok(list);
        })
    .WithTags("Library")
    .WithSummary("List all books with ETag (randomly 304)")
    .WithDescription("Same list as GET /books with an ETag header. About 50% of the calls return "
                     + "304 Not Modified with no body, whether or not the client sends If-None-Match.");

app.MapGet("/books_circuit",
        async (bool? fail, BooksCircuit circuit, HttpResponse response, CancellationToken ct) =>
        {
            var (list, fallback) = await circuit.ListAsync(fail, ct);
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
