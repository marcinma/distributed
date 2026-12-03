using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "PUT /books/{isbn}/borrow":
///   topic borrow-requests --(BorrowRequest)--> BorrowProcessor --(BorrowResult)--> topic borrow-results
/// Same BookStore (PostgreSQL) as the REST API: a book borrowed over Kafka is borrowed for REST, too.
/// </summary>
public sealed class BorrowProcessor(IServiceScopeFactory scopes, IOptions<KafkaOptions> options, ILogger<BorrowProcessor> log)
    : KafkaProcessor<BorrowRequest, BorrowResult>(scopes, options, log)
{
    protected override string InputTopic => "borrow-requests";
    protected override string OutputTopic => "borrow-results";
    protected override string GroupId => "library-service-borrows";

    protected override async Task<BorrowResult> HandleAsync(BorrowRequest request, BookStore store, CancellationToken ct)
    {
        Log.LogInformation("Request {RequestId}: borrow {Isbn}", request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);       // exercise 05/ex2: broken -> DLQ
        BorrowResult result;
        try
        {
            var book = await store.BorrowAsync(request.Isbn ?? "", ct);
            result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.Borrowed, $"Borrowed {book.Title}", book);
        }
        catch (BookNotFoundException e)
        {
            result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.NotFound, e.Message, null);
        }
        catch (BookAlreadyBorrowedException e)
        {
            result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.AlreadyBorrowed, e.Message, null);
        }
        Log.LogInformation("Result  {RequestId}: {Status} - {Message}", result.RequestId, result.Status, result.Message);
        return result;
    }
}
