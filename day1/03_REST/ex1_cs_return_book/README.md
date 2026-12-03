# 03_REST / ex1 (C#) – `PUT /books/{isbn}/return` in an ASP.NET Core minimal API





## Small example

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<BookStore>();
var app = builder.Build();

app.MapGet("/books", (BookStore store) => TypedResults.Ok(store.List()));

app.MapPut("/books/{isbn}/renew",
    Results<Ok<Book>, NotFound<ErrorMessage>, Conflict<ErrorMessage>> (string isbn, BookStore store) =>
    {
        try { return TypedResults.Ok(store.Renew(isbn)); }                                 // 200 + JSON
        catch (BookNotFoundException e) { return TypedResults.NotFound(new ErrorMessage(e.Message)); }   // 404
        catch (BookNotBorrowedException e) { return TypedResults.Conflict(new ErrorMessage(e.Message)); } // 409
    });

app.Run();
```

```csharp
public sealed record Book(string Isbn, string Title, bool Borrowed);     // JSON: {"isbn":..,"title":..,"borrowed":..}
var borrowed = current with { Borrowed = true };                        // copy of a record with one change
```

## Task

**A – the C# library** (project `Library.Api`, SDK `Microsoft.NET.Sdk.Web`, `net10.0`)

1. `Book`, `ErrorMessage` records; `BookStore` (singleton) with the same 5 books as the Java example,
   `List()` (sorted by ISBN) and `Borrow(isbn)` with `BookNotFoundException` / `BookAlreadyBorrowedException`.
   Use `ConcurrentDictionary.TryUpdate` so that two parallel borrows cannot both win.
2. `Program.cs`: `GET /books`, `PUT /books/{isbn}/borrow` (200, 404, 409), OpenAPI + Swagger UI.
3. `GET /books_etag`: list + `ETag` header, randomly `304`. Compute the ETag with SHA-256 over the list –
   **not** `GetHashCode()` (it is different in every .NET process).
4. `GET /books_circuit?fail=true|false`: Polly pipeline fallback → circuit breaker
   (failure ratio 0.66, minimum 3 calls, break 5 s), headers `X-Circuit-State` and `X-Fallback`.
5. `docker-compose.yml`: `build` (`mcr.microsoft.com/dotnet/sdk:10.0`, `dotnet publish`), `library-server`
   (`mcr.microsoft.com/dotnet/aspnet:10.0`, port 8080, healthcheck), curl client.

**B – return**

6. `BookNotBorrowedException` and `BookStore.Return(isbn)`: unknown → 404, not borrowed →
   `"Book <isbn> (<title>) is not borrowed"` (409), else `Borrowed = false` with `TryUpdate`.
7. `PUT /books/{isbn}/return` → 200 + book, 404, 409. Curl service `client-return`.

### Test

```bash
docker compose up -d build --wait
docker compose up -d library-server --wait
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/return   # 409 – not borrowed
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/borrow   # 200
curl -s -i -X PUT http://localhost:8080/books/978-0134685991/return   # 200, "borrowed":false
curl -s -i -X PUT http://localhost:8080/books/123/return              # 404
for i in 1 2 3 4 5 6; do curl -s -i "http://localhost:8080/books_circuit?fail=true" | grep -i "^x-"; done
docker compose down
```

On Windows PowerShell use `curl.exe`. Swagger UI: http://localhost:8080/swagger.
Without Docker: `dotnet run --project Library.Api` (needs the .NET 10 SDK).

### Questions

- Same as `../ex1_return_book`: `409` vs. `400`, is `PUT .../return` idempotent, `PATCH` instead?
- Why does `Results<Ok<Book>, NotFound<…>, Conflict<…>>` give a better OpenAPI document than returning `IResult`?
- Java's circuit breaker needs 2 good calls to close (`successThreshold = 2`), Polly needs one. What is the risk?
- Why must the ETag not use `string.GetHashCode()`? What happens with two server instances behind a load balancer?

## Solution

`solution/` – complete project (`Library.Api`), see `solution/README.md`.
