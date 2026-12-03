using Akka.Actor;
using Akka.Hosting;
using Library.Api.Actors;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "borrow", day 2 / 02 (C# twin of the Pekko library):
///   topic borrow-requests --(BorrowRequest)--> Ask BookActor(isbn).Borrow --(BorrowResult)--> topic borrow-results
/// The state of the book is the event-sourced BookActor (journal in PostgreSQL), not the books table of the REST API.
/// </summary>
public sealed class BorrowProcessor(
    IServiceScopeFactory scopes, IOptions<KafkaOptions> options, IRequiredActor<BookActor> books,
    AkkaSettings akka, IServiceProvider services, ILogger<BorrowProcessor> log)
    : ActorProcessor<BorrowRequest, BorrowResult>(scopes, options, books, akka, services, log)
{
    protected override string InputTopic => "borrow-requests";
    protected override string OutputTopic => "borrow-results";
    protected override string GroupId => "library-service-borrows";

    protected override async Task<BorrowResult> HandleAsync(BorrowRequest request, IServiceProvider scope, CancellationToken ct)
    {
        Log.LogInformation("Request {RequestId}: borrow {Isbn}", request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);       // broken -> DLQ (day 1 / 05 ex2)

        var reply = await Books.Ask<BookReply>(new Borrow(request.Isbn!, request.RequestId!), AskTimeout, ct);
        var status = reply.Status switch
        {
            "BORROWED" => BorrowStatus.Borrowed,
            "ALREADY_BORROWED" => BorrowStatus.AlreadyBorrowed,
            _ => BorrowStatus.NotFound
        };
        var book = status == BorrowStatus.Borrowed ? new Book(request.Isbn!, reply.Title!, true) : null;
        return new BorrowResult(request.RequestId, request.Isbn, status, reply.Message, book);
    }
}
