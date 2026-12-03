using Akka.Actor;
using Akka.Hosting;
using Library.Api.Actors;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "return", exercise 02/ex1 (C#):
///   topic return-requests --(ReturnRequest)--> Ask BookActor(isbn).Return --(ReturnResult)--> topic return-results
/// Exercise 02/ex3: a successful return with memberId also releases the member's slot.
/// Same book actor as BorrowProcessor - sharding makes sure there is only one per ISBN, so borrow and return of one
/// book never run at the same time (unlike the two consumer groups of 03_Sharding).
/// </summary>
public sealed class ReturnProcessor(
    IServiceScopeFactory scopes, IOptions<KafkaOptions> options, IRequiredActor<BookActor> books,
    IRequiredActor<MemberActor> members, AkkaSettings akka, IServiceProvider services, ILogger<ReturnProcessor> log)
    : ActorProcessor<ReturnRequest, ReturnResult>(scopes, options, books, members, akka, services, log)
{
    protected override string InputTopic => "return-requests";
    protected override string OutputTopic => "return-results";
    protected override string GroupId => "library-service-returns";

    protected override async Task<ReturnResult> HandleAsync(ReturnRequest request, IServiceProvider scope, CancellationToken ct)
    {
        Log.LogInformation("Request {RequestId}: return {Isbn}", request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);

        var reply = await Books.Ask<BookReply>(new Return(request.Isbn!, request.RequestId!), AskTimeout, ct);
        var status = reply.Status switch
        {
            "RETURNED" => ReturnStatus.Returned,
            "NOT_BORROWED" => ReturnStatus.NotBorrowed,
            _ => ReturnStatus.NotFound
        };
        var book = status == ReturnStatus.Returned ? new Book(request.Isbn!, reply.Title!, false) : null;

        // Exercise 02/ex3: a successful return with memberId frees the member's slot (Release is idempotent)
        if (status == ReturnStatus.Returned && !string.IsNullOrWhiteSpace(request.MemberId))
        {
            var released = await Members.Ask<MemberReply>(
                new Release(request.MemberId!, request.RequestId!, request.Isbn!), AskTimeout, ct);
            Log.LogInformation("Return {RequestId}: member {Member} -> {Message}", request.RequestId, request.MemberId,
                released.Message);
        }
        return new ReturnResult(request.RequestId, request.Isbn, status, reply.Message, book);
    }
}
