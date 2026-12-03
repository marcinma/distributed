using System.Security.Cryptography;
using System.Text;
using Library.Api;
using Library.Api.Kafka;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.EntityFrameworkCore;
using Polly;
using Polly.CircuitBreaker;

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
//   GET  /health/ready, /health/live -> health checks (database check in "ready")       (exercise 04/ex3)
//   Kafka: borrow-requests -> borrow-results, return-requests -> return-results           (exercise 05/ex1)
//   OpenAPI: /openapi/v1.json, Swagger UI: /swagger
//
// Exercise 04/ex3: GET /books, POST /books, borrow and return run in Polly pipelines (DbResilience).
// Database down: GET /books answers from the last copy (X-Fallback: true), writes answer 503 + Retry-After.

var builder = WebApplication.CreateBuilder(args);

// Exercise 04/ex1: PostgreSQL. Connection string "Library" from appsettings.json;
// Docker Compose overrides it with the environment variable ConnectionStrings__Library.
builder.Services.AddDbContext<LibraryDbContext>(options => options
    .UseNpgsql(builder.Configuration.GetConnectionString("Library"))
    .UseAsyncSeeding((context, _, ct) => LibraryDbContext.SeedAsync(context, ct)));

builder.Services.AddScoped<BookStore>();          // one per request, like the DbContext it uses
builder.Services.AddSingleton<BooksCircuit>();
builder.Services.AddSingleton<ShardBookStore>();    // day 2 / 03: in-memory state of this instance's Kafka shard

// Exercise 04/ex3: two resilience pipelines for the database (see DbResilience) and a health check
builder.Services.AddResiliencePipeline(DbResilience.ReadPipeline, (pipeline, context) =>
    DbResilience.Configure(pipeline, DbResilience.ReadPipeline, TimeSpan.FromSeconds(2),
        context.ServiceProvider.GetRequiredService<ILoggerFactory>().CreateLogger<DbResilience>()));
builder.Services.AddResiliencePipeline(DbResilience.WritePipeline, (pipeline, context) =>
    DbResilience.Configure(pipeline, DbResilience.WritePipeline, TimeSpan.FromSeconds(3),
        context.ServiceProvider.GetRequiredService<ILoggerFactory>().CreateLogger<DbResilience>()));
builder.Services.AddSingleton<DbResilience>();
// Exercise 05/ex1: the same library over Kafka - two background processors in this process.
// A failing processor stops alone (like a Quarkus channel with failure strategy "fail"); REST keeps running.
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddHostedService<BorrowProcessor>();
// Day 2 / 03: ReturnProcessor is OFF. It has its own consumer group, and Kafka may give its partition 0 to
// library-2 while the borrow group gives partition 0 to library-1 - then returns would reach an instance that
// does not hold the borrow. Sharded state needs ONE owner per partition for all its operations.
// builder.Services.AddHostedService<ReturnProcessor>();
builder.Services.Configure<HostOptions>(options =>
    options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.Ignore);

builder.Services.AddHealthChecks()
    .AddDbContextCheck<LibraryDbContext>("database", tags: ["ready"]);   // SELECT 1 with the DbContext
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

// Exercise 04/ex3: readiness = can we serve requests (database check); liveness = is the process alive (no checks)
app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready"),
    ResponseWriter = HealthResponse.WriteAsync
});
app.MapHealthChecks("/health/live", new HealthCheckOptions
{
    Predicate = _ => false,
    ResponseWriter = HealthResponse.WriteAsync
});

// Exercise 04/ex3: Retry -> CircuitBreaker -> Timeout around the database call; fallback = catch block
app.MapGet("/books",
        async Task<Results<Ok<List<Book>>, JsonHttpResult<ErrorMessage>>> (
            BookStore store, DbResilience db, HttpResponse response, CancellationToken ct) =>
        {
            try
            {
                var books = await db.Read.ExecuteAsync(async token => await store.ListAsync(token), ct);
                db.LastBooksFromDb = books;
                response.Headers["X-Fallback"] = "false";
                return TypedResults.Ok(books);
            }
            catch (Exception e) when (e is BrokenCircuitException || DbResilience.IsDatabaseProblem(e))
            {
                // Fallback: database not reachable (or circuit OPEN) -> last copy, or 503 if there is none
                response.Headers["X-Circuit-State"] = DbResilience.State(DbResilience.ReadPipeline);
                if (db.LastBooksFromDb is not { } cached)
                {
                    return Unavailable(response);
                }
                response.Headers["X-Fallback"] = "true";
                return TypedResults.Ok(cached);
            }
        })
    .WithTags("Library")
    .WithSummary("List all books")
    .WithDescription("Returns all books with their current borrow state. Header X-Fallback: true = cached copy, "
                     + "database not reachable. 503 = database not reachable and no cached copy yet.");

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
        async Task<Results<Created<Book>, Conflict<ErrorMessage>, JsonHttpResult<ErrorMessage>>> (
            NewBook newBook, BookStore store, DbResilience db, HttpResponse response, CancellationToken ct) =>
        {
            try
            {
                var created = await db.Write.ExecuteAsync(
                    async token => await store.AddBookAsync(newBook.Isbn!, newBook.Title!, token), ct);
                return TypedResults.Created($"/books/{created.Isbn}", created);     // 201 + Location header
            }
            catch (BookAlreadyExistsException e)
            {
                return TypedResults.Conflict(new ErrorMessage(e.Message));
            }
            catch (Exception e) when (e is BrokenCircuitException || DbResilience.IsDatabaseProblem(e))
            {
                return Unavailable(response);
            }
        })
    .ProducesValidationProblem()
    .WithTags("Library")
    .WithSummary("Add a book")
    .WithDescription("Adds a new, not borrowed book. The Location header points to GET /books/{isbn}. "
                     + "400 = invalid body, 409 = a book with this ISBN exists already, "
                     + "503 = database not reachable, try again after Retry-After seconds.");

app.MapPut("/books/{isbn}/borrow",
        async Task<Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>, JsonHttpResult<ErrorMessage>>> (
            string isbn, BookStore store, DbResilience db, HttpResponse response, CancellationToken ct) =>
        {
            try
            {
                return TypedResults.Ok(await db.Write.ExecuteAsync(async token => await store.BorrowAsync(isbn, token), ct));
            }
            catch (BookNotFoundException e)                       // business result: not retried, not a failure
            {
                return TypedResults.NotFound(new ErrorMessage(e.Message));
            }
            catch (BookAlreadyBorrowedException e)
            {
                return TypedResults.Conflict(new ErrorMessage(e.Message));
            }
            catch (Exception e) when (e is BrokenCircuitException || DbResilience.IsDatabaseProblem(e))
            {
                // We do NOT know if the change was written (timeout after the UPDATE?). The client asks again later;
                // a second borrow answers 200 or 409 - both are safe (ex2).
                return Unavailable(response);
            }
        })
    .WithTags("Library")
    .WithSummary("Borrow a book")
    .WithDescription("Borrows the book with the given ISBN and returns the updated book. 409 = already borrowed.");

app.MapPut("/books/{isbn}/return",
        async Task<Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>, JsonHttpResult<ErrorMessage>>> (
            string isbn, BookStore store, DbResilience db, HttpResponse response, CancellationToken ct) =>
        {
            try
            {
                return TypedResults.Ok(await db.Write.ExecuteAsync(async token => await store.ReturnAsync(isbn, token), ct));
            }
            catch (BookNotFoundException e)                       // business result: not retried, not a failure
            {
                return TypedResults.NotFound(new ErrorMessage(e.Message));
            }
            catch (BookNotBorrowedException e)
            {
                return TypedResults.Conflict(new ErrorMessage(e.Message));
            }
            catch (Exception e) when (e is BrokenCircuitException || DbResilience.IsDatabaseProblem(e))
            {
                // We do NOT know if the change was written (timeout after the UPDATE?). The client asks again later;
                // a second borrow answers 200 or 409 - both are safe (ex2).
                return Unavailable(response);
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

// 503 Service Unavailable + Retry-After: a temporary problem, not a client error (exercise 04/ex3)
static JsonHttpResult<ErrorMessage> Unavailable(HttpResponse response)
{
    response.Headers.RetryAfter = DbResilience.RetryAfterSeconds;
    return TypedResults.Json(new ErrorMessage("Database not reachable, try again later"),
        statusCode: StatusCodes.Status503ServiceUnavailable);
}
