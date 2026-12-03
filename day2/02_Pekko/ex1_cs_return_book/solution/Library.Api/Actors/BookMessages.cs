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

/// <summary>Stored event (journal): the book was borrowed.</summary>
public sealed record BookBorrowed(string Isbn);

/// <summary>Stored event (exercise 02/ex1). A NEW event type: old journals simply do not contain it.</summary>
public sealed record BookReturned(string Isbn);

/// <summary>State in memory, rebuilt from the events.</summary>
public sealed record BookState(bool Borrowed);
