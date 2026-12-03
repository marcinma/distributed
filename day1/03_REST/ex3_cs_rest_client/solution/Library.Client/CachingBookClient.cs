using System.Net;
using System.Net.Http.Json;

namespace Library.Client;

/// <summary>Where the answer came from.</summary>
public enum Source { Fresh, Cache, Reload }

public sealed record Result(List<Book> Books, Source Source, int HttpStatus, string? Etag);

/// <summary>
/// Reads the book list from GET /books_etag and keeps a local copy with its ETag.
///
///   200                              -> store the new list and its ETag ("fresh")
///   304 + same ETag as our copy      -> use the local copy ("cache")
///   304 but no copy, or another ETag -> our copy is missing or old: load GET /books ("reload")
///
/// The last case matters: the demo server sends 304 at random, even when the list has changed.
/// A correct client never trusts a 304 blindly; it compares the ETag.
/// </summary>
public sealed class CachingBookClient(LibraryApi api)
{
    private readonly SemaphoreSlim _lock = new(1, 1);
    private List<Book>? _cachedBooks;
    private string? _cachedEtag;

    public async Task<Result> BooksAsync(CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            using var response = await api.ListBooksWithEtagAsync(_cachedEtag, ct);
            var status = (int)response.StatusCode;
            var etag = response.Headers.ETag?.Tag;

            if (response.StatusCode == HttpStatusCode.OK)
            {
                _cachedBooks = await response.Content.ReadFromJsonAsync<List<Book>>(ct) ?? [];
                _cachedEtag = etag;
                return new Result(_cachedBooks, Source.Fresh, status, etag);
            }

            if (response.StatusCode == HttpStatusCode.NotModified)
            {
                if (_cachedBooks is not null && etag == _cachedEtag)
                {
                    return new Result(_cachedBooks, Source.Cache, status, etag);
                }
                // 304, but we have no copy or an old one -> load the full list.
                _cachedBooks = await api.ListBooksAsync(ct);
                _cachedEtag = etag;
                return new Result(_cachedBooks, Source.Reload, status, etag);
            }

            throw new InvalidOperationException($"Unexpected HTTP status {status} from GET /books_etag");
        }
        finally
        {
            _lock.Release();
        }
    }
}
