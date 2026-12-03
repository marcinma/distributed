using System.Text.Json;
using System.Text.Json.Serialization;

namespace Library.Api.Kafka;

// Messages of the Kafka library (exercise 05/ex1). Same JSON format as the Java (Quarkus) Kafka example,
// so Java and C# clients / services can be mixed: {"requestId":"...","isbn":"..."}, status as text.

/// <summary>Topic "borrow-requests" (client -> library), Kafka key = isbn.</summary>
/// <param name="RequestId">correlation id, chosen by the client; copied into the answer</param>
public sealed record BorrowRequest(string? RequestId, string? Isbn);

/// <summary>Topic "borrow-results" (library -> clients), Kafka key = isbn.</summary>
/// <param name="Book">updated book when the status is BORROWED, otherwise null</param>
public sealed record BorrowResult(string? RequestId, string? Isbn, BorrowStatus Status, string Message, Book? Book);

/// <summary>REST mapping: BORROWED = 200, NOT_FOUND = 404, ALREADY_BORROWED = 409.</summary>
[JsonConverter(typeof(JsonStringEnumConverter<BorrowStatus>))]
public enum BorrowStatus
{
    [JsonStringEnumMemberName("BORROWED")] Borrowed,
    [JsonStringEnumMemberName("NOT_FOUND")] NotFound,
    [JsonStringEnumMemberName("ALREADY_BORROWED")] AlreadyBorrowed
}

/// <summary>Topic "return-requests" (client -> library), Kafka key = isbn. Exercise 05/ex1.</summary>
public sealed record ReturnRequest(string? RequestId, string? Isbn);

/// <summary>Topic "return-results" (library -> clients), Kafka key = isbn. Exercise 05/ex1.</summary>
public sealed record ReturnResult(string? RequestId, string? Isbn, ReturnStatus Status, string Message, Book? Book);

/// <summary>REST mapping: RETURNED = 200, NOT_FOUND = 404, NOT_BORROWED = 409.</summary>
[JsonConverter(typeof(JsonStringEnumConverter<ReturnStatus>))]
public enum ReturnStatus
{
    [JsonStringEnumMemberName("RETURNED")] Returned,
    [JsonStringEnumMemberName("NOT_FOUND")] NotFound,
    [JsonStringEnumMemberName("NOT_BORROWED")] NotBorrowed
}

/// <summary>
/// Day 2 / 01 ex3: a FACT for other services on topic "book-events" (statistics, notifications, search index),
/// Kafka key = isbn. eventId is derived from requestId, so a repeated processing gives the SAME event.
/// </summary>
/// <param name="At">time of the borrow, milliseconds since 1970 (like the Java version)</param>
public sealed record BookEvent(string EventId, string RequestId, string Isbn, string Type, string Title, long At);

/// <summary>Day 2 / 01 ex3: everything one borrow request produces - the answer and (for a new borrow) the event.</summary>
public sealed record BorrowOutcome(BorrowResult Result, BookEvent? Event);

/// <summary>JSON settings for all Kafka messages: camelCase names, like Jackson in the Java services.</summary>
public static class KafkaJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);
}
