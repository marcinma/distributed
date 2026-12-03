using System.Net.Http.Headers;
using System.Net.Http.Json;

namespace Library.Client;

/// <summary>
/// Typed HTTP client for the library server (C# version of the Quarkus @RegisterRestClient interface).
/// The HttpClient comes from IHttpClientFactory with BaseAddress and timeouts from Program.cs.
///
/// Methods that return HttpResponseMessage give access to the status code and the headers (ETag / 304).
/// The CALLER must dispose that response (using), otherwise the connection is not given back to the pool.
/// </summary>
public sealed class LibraryApi(HttpClient http)
{
    /// <summary>GET /books - always 200 with the full list.</summary>
    public async Task<List<Book>> ListBooksAsync(CancellationToken ct = default) =>
        await http.GetFromJsonAsync<List<Book>>("books", ct) ?? [];

    /// <summary>GET /books_etag, with If-None-Match when we already have a copy.</summary>
    public Task<HttpResponseMessage> ListBooksWithEtagAsync(string? ifNoneMatch, CancellationToken ct = default)
    {
        var request = new HttpRequestMessage(HttpMethod.Get, "books_etag");
        if (ifNoneMatch is not null)
        {
            request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Parse(ifNoneMatch));
        }
        return http.SendAsync(request, ct);
    }

    /// <summary>PUT /books/{isbn}/borrow - 200, 404 or 409. HttpClient does not throw for 4xx.</summary>
    public Task<HttpResponseMessage> BorrowAsync(string isbn, CancellationToken ct = default) =>
        http.PutAsync($"books/{Uri.EscapeDataString(isbn)}/borrow", content: null, ct);
}
