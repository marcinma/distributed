namespace Library.Api.Kafka;

/// <summary>
/// A request that can never be processed ("poison message"), for example without requestId or isbn
/// (exercise 05/ex2). Goes to the dead letter queue - it would fail again on every retry.
/// </summary>
public sealed class InvalidRequestException(string message) : Exception(message);

/// <summary>Checks the fields every request needs (exercise 05/ex2).</summary>
public static class RequestValidator
{
    /// <summary>
    /// A missing or blank requestId or isbn is a broken request.
    /// An unknown ISBN like "123" is NOT broken - it still gets the business answer NOT_FOUND.
    /// </summary>
    /// <exception cref="InvalidRequestException">requestId or isbn is missing</exception>
    public static void Check(string? requestId, string? isbn)
    {
        if (string.IsNullOrWhiteSpace(requestId))
        {
            throw new InvalidRequestException("requestId is missing");
        }
        if (string.IsNullOrWhiteSpace(isbn))
        {
            throw new InvalidRequestException("isbn is missing");
        }
    }
}
