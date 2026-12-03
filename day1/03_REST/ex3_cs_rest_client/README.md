# 03_REST / ex3 (C#) – Typed HTTP client with an ETag cache

**Goal:** the C# version of `../ex3_rest_client`: write the *client side* of the library as a reusable C#
component – a **typed client** from `IHttpClientFactory` – and a small cache that uses `ETag` / `304 Not Modified`
correctly. The server is the API from `../ex2_cs_add_book/solution` (its `GET /books_etag` answers `304` at random).



## Small example

```csharp
builder.Services.AddHttpClient<LibraryApi>(c => c.BaseAddress = new Uri("http://localhost:8080/"));

public sealed class LibraryApi(HttpClient http)
{
    public async Task<List<Book>> ListBooksAsync() => await http.GetFromJsonAsync<List<Book>>("books") ?? [];

    public Task<HttpResponseMessage> ListBooksWithEtagAsync(string? etag)
    {
        var request = new HttpRequestMessage(HttpMethod.Get, "books_etag");
        if (etag is not null) request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Parse(etag));
        return http.SendAsync(request);
    }
}

using var r = await api.ListBooksWithEtagAsync("\"1a2b3c\"");
if (r.StatusCode == HttpStatusCode.NotModified) { /* use my copy - if r.Headers.ETag matches! */ }
var books = await r.Content.ReadFromJsonAsync<List<Book>>();
```

## Task

New console project `Library.Client` (`Microsoft.Extensions.Hosting`, `Microsoft.Extensions.Http`):

1. `Book` record (copy of the JSON format, no shared code with the server).
2. `LibraryApi` typed client: `GET /books`, `GET /books_etag` (with `If-None-Match`), `PUT /books/{isbn}/borrow`.
3. `CachingBookClient`: `200` → store list + ETag (FRESH); `304` + same ETag → copy (CACHE);
   `304` without copy or with another ETag → load `GET /books` (RELOAD).
4. `Program.cs`: arguments `[rounds] [isbn]` – read `rounds` times, borrow, read again; exit code 1 when the
   borrow fails. URL from `Library:Url`, connect timeout 2 s, request timeout 5 s.
5. Compose: build both projects; service `library-client` (image `mcr.microsoft.com/dotnet/runtime:10.0`,
   env `Library__Url=http://library-server:8080`).

### Test

```bash
docker compose run --rm build
docker compose up -d library-server --wait
docker compose run --rm library-client                        # 5 reads: FRESH / CACHE / RELOAD
docker compose run --rm library-client 5 978-0134685991       # read, borrow (ETag changes), read again
docker compose run --rm library-client 5 978-0134685991       # borrow again -> HTTP 409, exit code 1
docker compose down
```

### Questions

- After the borrow, the next `304` carries a **new** ETag. What would a naive client (that trusts every `304`) show?
- Why must every `HttpResponseMessage` be disposed? Why should you not create `new HttpClient()` for every call?
- `LibraryApi` gets its `HttpClient` from `IHttpClientFactory`. What does the factory do for you (handler pooling, DNS changes)?

## Solution

`solution/` – complete projects (copy of `../ex2_cs_add_book/solution` plus `Library.Client`, see `solution/README.md`).
