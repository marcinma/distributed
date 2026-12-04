using System.Collections.Concurrent;
using Library.Lra;

// Book service = LRA participant (exercise 04/ex1, C#). In-memory books (same 5 books).
//
//   GET /books                     all books
//   PUT /books/{isbn}/borrow       joins the caller's LRA (header Long-Running-Action), borrows - or 404 / 409
//   PUT /books/compensate          called by the coordinator: LRA cancelled -> give the book back
//   PUT /books/complete            called by the coordinator: LRA closed    -> the borrow is final
//
// Config: Lra:CoordinatorUrl (env Lra__CoordinatorUrl), Lra:SelfUrl = how the COORDINATOR reaches this service.

var builder = WebApplication.CreateBuilder(args);
var coordinator = builder.Configuration["Lra:CoordinatorUrl"] ?? "http://localhost:50000/lra-coordinator";
var self = builder.Configuration["Lra:SelfUrl"] ?? "http://localhost:8081";
builder.Services.AddHttpClient<LraClient>(c => c.BaseAddress = new Uri(coordinator.TrimEnd('/') + "/"));

var app = builder.Build();
var log = app.Logger;

var books = new ConcurrentDictionary<string, Book>(new Dictionary<string, Book>
{
    ["978-0132350884"] = new("978-0132350884", "Clean Code", false),
    ["978-0201633610"] = new("978-0201633610", "Design Patterns", false),
    ["978-0134685991"] = new("978-0134685991", "Effective Java", false),
    ["978-1617294945"] = new("978-1617294945", "Spring in Action", false),
    ["978-0596007126"] = new("978-0596007126", "Head First Design Patterns", false)
});
var borrowedIn = new ConcurrentDictionary<string, string>();       // LRA id -> ISBN, to compensate

app.MapGet("/books", () => books.Values.OrderBy(b => b.Isbn, StringComparer.Ordinal));

app.MapPut("/books/{isbn}/borrow", async (string isbn, HttpRequest request, LraClient lra, CancellationToken ct) =>
{
    // Like @LRA(MANDATORY, end = false): only inside the caller's LRA; join it FIRST, then do the step.
    if (Lra.IdOf(request) is not { } lraId)
    {
        return Results.Json(new ErrorMessage("No LRA (header Long-Running-Action missing)"), statusCode: 412);
    }
    if (!await lra.JoinAsync(lraId, new Uri($"{self}/books/compensate"), new Uri($"{self}/books/complete"), data: isbn, ct: ct))
    {
        return Results.Json(new ErrorMessage($"LRA {Lra.Short(lraId)} is not active any more"), statusCode: 412);
    }

    if (!books.TryGetValue(isbn, out var current))
    {
        return Results.NotFound(new ErrorMessage($"No book with ISBN {isbn}"));
    }
    var borrowed = current with { Borrowed = true };
    if (current.Borrowed || !books.TryUpdate(isbn, borrowed, current))
    {
        log.LogInformation("LRA {Lra}: {Isbn} already borrowed", Lra.Short(lraId), isbn);
        return Results.Conflict(new ErrorMessage($"Book {isbn} ({current.Title}) is already borrowed"));
    }
    borrowedIn[lraId.ToString()] = isbn;
    log.LogInformation("LRA {Lra}: borrowed {Isbn}", Lra.Short(lraId), isbn);
    return Results.Ok(borrowed);
});

// LRA cancelled: give back the book this LRA borrowed. Idempotent (second call: nothing to undo).
app.MapPut("/books/compensate", (HttpRequest request) =>
{
    var lraId = Lra.IdOf(request);
    if (lraId is not null && borrowedIn.TryRemove(lraId.ToString(), out var isbn))
    {
        books.AddOrUpdate(isbn, _ => throw new InvalidOperationException(), (_, b) => b with { Borrowed = false });
        log.LogInformation("LRA {Lra}: COMPENSATE -> {Isbn} is free again", Lra.Short(lraId), isbn);
    }
    else
    {
        log.LogInformation("LRA {Lra}: COMPENSATE -> nothing to undo", Lra.Short(lraId));
    }
    return Results.Text(Lra.Compensated);
});

// LRA closed: the borrow is final. Idempotent.
app.MapPut("/books/complete", (HttpRequest request) =>
{
    var lraId = Lra.IdOf(request);
    borrowedIn.TryRemove(lraId?.ToString() ?? "", out var isbn);
    log.LogInformation("LRA {Lra}: COMPLETE -> borrow of {Isbn} is final", Lra.Short(lraId), isbn ?? "-");
    return Results.Text(Lra.Completed);
});

app.Run();

public sealed record Book(string Isbn, string Title, bool Borrowed);
public sealed record ErrorMessage(string Error);
