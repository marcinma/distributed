using Akka.Actor;
using Akka.Cluster;
using Akka.Cluster.Sharding;
using Akka.Event;
using Akka.Persistence;

namespace Library.Api.Actors;

/// <summary>
/// One actor per book (entity id = ISBN) - C# twin of the Pekko BookActor.
///
/// - Cluster Sharding: exactly one BookActor per ISBN in the whole cluster; messages for that ISBN go to its node.
/// - One message at a time: two borrows of the same book never run in parallel, so no locks are needed.
/// - Event sourcing: a successful borrow stores the event BookBorrowed in PostgreSQL (Akka.Persistence.Sql). When the
///   actor starts again (restart, or moved to another node) Akka replays its events and the book is still borrowed.
///
/// The rule: command -> check state -> PERSIST event -> event handler changes state -> reply.
/// </summary>
public sealed class BookActor : ReceivePersistentActor
{
    public const string TypeName = "Book";

    private readonly string _isbn;
    private readonly string? _title;                         // null = unknown ISBN
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private BookState _state = new(false);

    public override string PersistenceId { get; }

    public BookActor(string isbn)
    {
        _isbn = isbn;
        _title = Catalog.Title(isbn);
        PersistenceId = $"{TypeName}|{isbn}";               // like Pekko: "Book|978-..."

        // Replay: the event handler runs for every stored event. No checks, no side effects.
        Recover<BookBorrowed>(Apply);
        Recover<BookReturned>(Apply);

        Command<Borrow>(OnBorrow);
        Command<Return>(OnReturn);                           // exercise 02/ex1

        _log.Info("BookActor {0} started on {1}", isbn, Cluster.Get(Context.System).SelfAddress);
    }

    private void OnBorrow(Borrow command)
    {
        if (_title is null)
        {
            Reply(command.RequestId, "borrow", new BookReply("NOT_FOUND", $"No book with ISBN {_isbn}", null));
            return;
        }
        if (_state.Borrowed)
        {
            Reply(command.RequestId, "borrow",
                new BookReply("ALREADY_BORROWED", $"Book {_isbn} ({_title}) is already borrowed", _title));
            return;
        }
        // Store the event first; reply only after it is saved in PostgreSQL (Sender is kept for the callback).
        Persist(new BookBorrowed(_isbn), evt =>
        {
            Apply(evt);
            Reply(command.RequestId, "borrow", new BookReply("BORROWED", $"Borrowed {_title}", _title));
        });
    }

    /// <summary>Exercise 02/ex1: same pattern as OnBorrow - check the state, persist the event, then reply.</summary>
    private void OnReturn(Return command)
    {
        if (_title is null)
        {
            Reply(command.RequestId, "return", new BookReply("NOT_FOUND", $"No book with ISBN {_isbn}", null));
            return;
        }
        if (!_state.Borrowed)
        {
            Reply(command.RequestId, "return",
                new BookReply("NOT_BORROWED", $"Book {_isbn} ({_title}) is not borrowed", _title));
            return;
        }
        Persist(new BookReturned(_isbn), evt =>
        {
            Apply(evt);
            Reply(command.RequestId, "return", new BookReply("RETURNED", $"Returned {_title}", _title));
        });
    }

    // ---- event handlers: only change the state ----

    private void Apply(BookBorrowed _) => _state = _state with { Borrowed = true };

    private void Apply(BookReturned _) => _state = _state with { Borrowed = false };

    private void Reply(string requestId, string action, BookReply reply)
    {
        _log.Info("BookActor {0}: {1} request {2} -> {3}", _isbn, action, requestId, reply.Status);
        Sender.Tell(reply);
    }
}

/// <summary>Sharding: which entity (ISBN) a message is for, and which shard (hash of the ISBN, 30 shards).</summary>
public sealed class BookMessageExtractor() : HashCodeMessageExtractor(30)
{
    public override string? EntityId(object message) => message switch
    {
        IBookCommand command => command.Isbn,
        ShardRegion.StartEntity start => start.EntityId,
        _ => null
    };
}
