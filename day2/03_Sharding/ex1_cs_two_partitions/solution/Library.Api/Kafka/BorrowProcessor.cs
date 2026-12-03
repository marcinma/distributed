using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "PUT /books/{isbn}/borrow":
///   topic borrow-requests --(BorrowRequest)--> BorrowProcessor --(BorrowResult)--> topic borrow-results
///
/// Day 2 / 03 ex1: SHARDING. borrow-requests has 2 partitions, the key is the ISBN, two instances share the consumer
/// group. Each instance handles the books of its partition(s) with its own in-memory ShardBookStore.
/// The answer says who handled it: "[library-1, partition 0]".
/// </summary>
public sealed class BorrowProcessor(IServiceScopeFactory scopes, IOptions<KafkaOptions> options, ILogger<BorrowProcessor> log)
    : KafkaProcessor<BorrowRequest, BorrowResult>(scopes, options, log)
{
    protected override string InputTopic => "borrow-requests";
    protected override string OutputTopic => "borrow-results";
    protected override string GroupId => "library-service-borrows";

    protected override Task<BorrowResult> HandleAsync(BorrowRequest request, ConsumeResult<string, string> record,
        IServiceProvider services, CancellationToken ct)
    {
        var where = Where(record);
        Log.LogInformation("{Where} Request {RequestId}: borrow {Isbn}", where, request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);       // broken -> DLQ (day 1 / 05 ex2)

        var store = services.GetRequiredService<ShardBookStore>();
        BorrowResult result;
        try
        {
            var book = store.Borrow(request.Isbn!);
            result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.Borrowed, $"{where} Borrowed {book.Title}", book);
        }
        catch (BookNotFoundException e)
        {
            result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.NotFound, $"{where} {e.Message}", null);
        }
        catch (BookAlreadyBorrowedException e)
        {
            result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.AlreadyBorrowed, $"{where} {e.Message}", null);
        }
        Log.LogInformation("{Where} Result  {RequestId}: {Status} - {Message}", where, result.RequestId, result.Status, result.Message);
        return Task.FromResult(result);
    }
}
