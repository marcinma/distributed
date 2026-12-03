using Akka.Actor;
using Akka.Hosting;
using Library.Api.Actors;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "borrow", day 2 / 02 (C# twin of the Pekko library):
///   topic borrow-requests --(BorrowRequest)--> Ask BookActor(isbn).Borrow --(BorrowResult)--> topic borrow-results
///
/// Exercise 02/ex3: a borrow WITH memberId is a small SAGA over two actors (this processor is the orchestrator):
///   1. MemberActor.Reserve  -- refused        -> LIMIT_REACHED (nothing to undo)
///   2. BookActor.Borrow     -- BORROWED       -> done
///                           -- other / error  -> 3.
///   3. MemberActor.Release  = compensation of step 1 (only if step 1 really created the slot), then the book's answer
/// </summary>
public sealed class BorrowProcessor(
    IServiceScopeFactory scopes, IOptions<KafkaOptions> options, IRequiredActor<BookActor> books,
    IRequiredActor<MemberActor> members, AkkaSettings akka, IServiceProvider services, ILogger<BorrowProcessor> log)
    : ActorProcessor<BorrowRequest, BorrowResult>(scopes, options, books, members, akka, services, log)
{
    protected override string InputTopic => "borrow-requests";
    protected override string OutputTopic => "borrow-results";
    protected override string GroupId => "library-service-borrows";

    protected override async Task<BorrowResult> HandleAsync(BorrowRequest request, IServiceProvider scope, CancellationToken ct)
    {
        Log.LogInformation("Request {RequestId}: borrow {Isbn} (member {Member})", request.RequestId, request.Isbn,
            request.MemberId ?? "-");
        RequestValidator.Check(request.RequestId, request.Isbn);       // broken -> DLQ (day 1 / 05 ex2)

        var reply = string.IsNullOrWhiteSpace(request.MemberId)
            ? await AskBook(request, ct)                               // as in ex1 / ex2
            : await BorrowSaga(request, ct);                           // exercise 02/ex3

        var status = reply.Status switch
        {
            "BORROWED" => BorrowStatus.Borrowed,
            "ALREADY_BORROWED" => BorrowStatus.AlreadyBorrowed,
            "LIMIT_REACHED" => BorrowStatus.LimitReached,
            _ => BorrowStatus.NotFound
        };
        var book = status == BorrowStatus.Borrowed ? new Book(request.Isbn!, reply.Title!, true) : null;
        return new BorrowResult(request.RequestId, request.Isbn, status, reply.Message, book);
    }

    private Task<BookReply> AskBook(BorrowRequest request, CancellationToken ct) =>
        Books.Ask<BookReply>(new Borrow(request.Isbn!, request.RequestId!), AskTimeout, ct);

    /// <summary>Exercise 02/ex3 - the borrow saga.</summary>
    private async Task<BookReply> BorrowSaga(BorrowRequest request, CancellationToken ct)
    {
        var id = request.RequestId!;

        // Step 1: reserve a slot at the member
        var reserved = await Members.Ask<MemberReply>(new Reserve(request.MemberId!, id, request.Isbn!), AskTimeout, ct);
        if (!reserved.Ok)
        {
            Log.LogInformation("Saga {RequestId}: step 1 failed ({Message}) -> LIMIT_REACHED", id, reserved.Message);
            return new BookReply("LIMIT_REACHED", reserved.Message, null);
        }
        Log.LogInformation("Saga {RequestId}: step 1 ok ({Message}), step 2: borrow {Isbn}", id, reserved.Message, request.Isbn);

        // Step 2: borrow the book
        BookReply bookReply;
        try
        {
            bookReply = await AskBook(request, ct);
        }
        catch (Exception e) when (e is AskTimeoutException or TaskCanceledException)
        {
            // We do not know if the book was borrowed. Compensate anyway? Here: yes - a repeated request
            // (same requestId) gets the stored answer of BookActor (ex2) and reserves again (Reserve is idempotent).
            Log.LogWarning("Saga {RequestId}: step 2 timed out -> compensation", id);
            await Compensate(request, reserved, ct);
            throw;                                                     // processor stops; the request is read again
        }

        if (bookReply.Status == "BORROWED")
        {
            Log.LogInformation("Saga {RequestId}: step 2 ok -> done", id);
            return bookReply;
        }
        Log.LogInformation("Saga {RequestId}: step 2 failed ({Status}) -> compensation", id, bookReply.Status);
        await Compensate(request, reserved, ct);
        return bookReply;
    }

    /// <summary>Compensation of step 1 - only if step 1 really created the slot (MemberReply.NewlyReserved).</summary>
    private async Task Compensate(BorrowRequest request, MemberReply reserved, CancellationToken ct)
    {
        if (!reserved.NewlyReserved)
        {
            Log.LogInformation("Saga {RequestId}: slot was not created by this saga -> nothing to release", request.RequestId);
            return;
        }
        var released = await Members.Ask<MemberReply>(
            new Release(request.MemberId!, request.RequestId!, request.Isbn!), AskTimeout, ct);
        Log.LogInformation("Saga {RequestId}: compensation -> {Message}", request.RequestId, released.Message);
    }
}
