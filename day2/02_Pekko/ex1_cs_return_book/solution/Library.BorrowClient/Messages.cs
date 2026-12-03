using System.Text.Json;

namespace Library.BorrowClient;

// Copy of the message format of the library service (no shared code, like the Java borrow-client).

public sealed record Book(string Isbn, string Title, bool Borrowed);

public sealed record BorrowRequest(string RequestId, string Isbn);

public sealed record BorrowResult(string? RequestId, string? Isbn, string Status, string Message, Book? Book);

public static class KafkaJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);
}
