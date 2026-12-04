using Library;

// Library REST service, one of three instances behind the OpenResty load balancer.
//
//   GET /books               -> all books; each call increases the memory metric;
//                               waits LIBRARY_DELAY_MS first (exercise 07/ex1: a slow instance)
//   PUT /books/{isbn}/borrow -> borrow (404 unknown ISBN, 409 already borrowed)
//   GET /metrics             -> {"instance":"library1","memory":120,"hits":12,"resetInSeconds":95}
//
// Every /books response has the header X-Instance with the name of this instance,
// so you can see which library the load balancer picked.
//
// Note: each instance has its own in-memory BookStore. A book borrowed on library1
// is still free on library2 and library3.
//
// Configuration (environment variables): LIBRARY_NAME, LIBRARY_DELAY_MS, ASPNETCORE_HTTP_PORTS (8080).

var builder = WebApplication.CreateBuilder(args);
builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});
builder.Services.AddSingleton<BookStore>();
builder.Services.AddSingleton<Metrics>();
builder.Services.AddHostedService<MetricsReset>();

var app = builder.Build();

// Exercise 07/ex1: artificial delay of GET /books in milliseconds (env LIBRARY_DELAY_MS, default 0)
var delayMs = app.Configuration.GetValue("LIBRARY_DELAY_MS", 0);
var metrics = app.Services.GetRequiredService<Metrics>();

// All /books endpoints: add the X-Instance header
var books = app.MapGroup("/books").AddEndpointFilter(async (context, next) =>
{
    context.HttpContext.Response.Headers["X-Instance"] = metrics.InstanceName;
    return await next(context);
});

books.MapGet("", async (BookStore store) =>
{
    if (delayMs > 0)
    {
        await Task.Delay(delayMs);
    }
    metrics.RecordHit();
    return Results.Ok(store.List());
});

books.MapPut("/{isbn}/borrow", (string isbn, BookStore store) =>
{
    try
    {
        return Results.Ok(store.Borrow(isbn));
    }
    catch (BookNotFoundException e)
    {
        return Results.NotFound(new ErrorMessage(e.Message));
    }
    catch (BookAlreadyBorrowedException e)
    {
        return Results.Conflict(new ErrorMessage(e.Message));
    }
});

// Read by the OpenResty load balancer every second
app.MapGet("/metrics", () => metrics.Snapshot());

app.Run();
