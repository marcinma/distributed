namespace Library.Api.Actors;

// Protocol of the BookActor (C# twin of BookActor.Command / Reply / Event / State in the Pekko version).
// Records are serialized by Akka.NET (JSON) when they go to another node or into the journal.

/// <summary>A command for one book. Isbn = entity id: sharding routes the message to the actor of this ISBN.</summary>
public interface IBookCommand
{
    string Isbn { get; }
}

/// <summary>Borrow this book. The answer goes to the sender (Ask).</summary>
public sealed record Borrow(string Isbn, string RequestId) : IBookCommand;

/// <summary>Return this book (exercise 02/ex1).</summary>
public sealed record Return(string Isbn, string RequestId) : IBookCommand;

/// <summary>Answer to Borrow and Return. Status: BORROWED, RETURNED, NOT_FOUND, ALREADY_BORROWED, NOT_BORROWED.</summary>
public sealed record BookReply(string Status, string Message, string? Title);

/// <summary>Stored event (journal): the book was borrowed. Exercise 02/ex2: + the request id (null in old events).</summary>
public sealed record BookBorrowed(string Isbn, string? RequestId = null);

/// <summary>Stored event (exercise 02/ex1). Exercise 02/ex2: + the request id (null in old events).</summary>
public sealed record BookReturned(string Isbn, string? RequestId = null);

/// <summary>Exercise 02/ex2: a request this actor already handled, with the answer status it got.</summary>
public sealed record Handled(string RequestId, string Status);

/// <summary>
/// State in memory, rebuilt from the events. Exercise 02/ex2: + the last handled requests (at most
/// <see cref="BookState.MaxRecent"/>), so a duplicate gets the same answer and no second event.
/// </summary>
public sealed record BookState(bool Borrowed, IReadOnlyList<Handled> Recent)
{
    public const int MaxRecent = 20;

    public static readonly BookState Empty = new(false, []);

    /// <summary>Status of an earlier request with this id, or null.</summary>
    public string? StatusOf(string requestId) => Recent.FirstOrDefault(h => h.RequestId == requestId)?.Status;

    /// <summary>New state with this request remembered; old events without id (null) add nothing.</summary>
    public BookState Remember(string? requestId, string status, bool borrowed) => requestId is null
        ? this with { Borrowed = borrowed }
        : new BookState(borrowed, Recent.Append(new Handled(requestId, status)).TakeLast(MaxRecent).ToList());
}
