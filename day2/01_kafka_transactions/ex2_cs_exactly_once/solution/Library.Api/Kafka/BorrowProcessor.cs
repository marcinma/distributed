using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "PUT /books/{isbn}/borrow":
///   topic borrow-requests --(BorrowRequest)--> BorrowProcessor --(BorrowResult)--> topic borrow-results
/// Same BookStore (PostgreSQL) as the REST API: a book borrowed over Kafka is borrowed for REST, too.
///
/// Day 2 / 01 ex1: IDEMPOTENT CONSUMER. Kafka delivers at least once - the same request can arrive twice
/// (client retry, re-read after a crash). A known request id gets the SAME answer again; BookStore is not called.
/// The answer is stored in processed_requests in the same DB transaction as the borrow.
/// </summary>
public sealed class BorrowProcessor(IServiceScopeFactory scopes, IOptions<KafkaOptions> options, ILogger<BorrowProcessor> log)
    : KafkaProcessor<BorrowRequest, BorrowResult>(scopes, options, log)
{
    protected override string InputTopic => "borrow-requests";
    protected override string OutputTopic => "borrow-results";
    protected override string GroupId => "library-service-borrows";

    protected override async Task<BorrowResult> HandleAsync(BorrowRequest request, IServiceProvider services, CancellationToken ct)
    {
        Log.LogInformation("Request {RequestId}: borrow {Isbn}", request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);       // broken -> DLQ (day 1 / 05 ex2)

        var db = services.GetRequiredService<LibraryDbContext>();
        var processed = services.GetRequiredService<ProcessedRequests>();
        var store = services.GetRequiredService<BookStore>();

        // One DB transaction: "known?" + borrow + "remember the answer". ExecuteUpdateAsync in BookStore
        // and SaveChangesAsync in ProcessedRequests use the same connection, so they join it.
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        if (await processed.FindAsync<BorrowResult>(request.RequestId!, ct) is { } known)
        {
            Log.LogWarning("Request {RequestId}: DUPLICATE, sending the same answer again ({Status})",
                request.RequestId, known.Status);
            return known;
        }

        BorrowResult result;
        try
        {
            var book = await store.BorrowAsync(request.Isbn!, ct);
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

        await processed.AddAsync(request.RequestId!, "borrow", result, ct);
        await tx.CommitAsync(ct);

        Log.LogInformation("Result  {RequestId}: {Status} - {Message}", result.RequestId, result.Status, result.Message);
        return result;
    }
}
