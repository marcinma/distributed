using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "PUT /books/{isbn}/return":
///   topic return-requests --(ReturnRequest)--> ReturnProcessor --(ReturnResult)--> topic return-results
/// Day 2 / 03: NOT registered in Program.cs. return-requests is partitioned like borrow-requests, but this processor
/// has its OWN consumer group, so the partition owners can differ from the borrow group - a return could reach an
/// instance that does not hold the borrow. (Fix: one consumer for both topics, or one topic "book-commands".)
/// </summary>
public sealed class ReturnProcessor(IServiceScopeFactory scopes, IOptions<KafkaOptions> options, ILogger<ReturnProcessor> log)
    : KafkaProcessor<ReturnRequest, ReturnResult>(scopes, options, log)
{
    protected override string InputTopic => "return-requests";
    protected override string OutputTopic => "return-results";
    protected override string GroupId => "library-service-returns";

    protected override Task<ReturnResult> HandleAsync(ReturnRequest request, ConsumeResult<string, string> record,
        IServiceProvider services, CancellationToken ct)
    {
        var where = Where(record);
        Log.LogInformation("{Where} Request {RequestId}: return {Isbn}", where, request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);

        var store = services.GetRequiredService<ShardBookStore>();
        ReturnResult result;
        try
        {
            var book = store.Return(request.Isbn!);
            result = new ReturnResult(request.RequestId, request.Isbn, ReturnStatus.Returned, $"{where} Returned {book.Title}", book);
        }
        catch (BookNotFoundException e)
        {
            result = new ReturnResult(request.RequestId, request.Isbn, ReturnStatus.NotFound, $"{where} {e.Message}", null);
        }
        catch (BookNotBorrowedException e)
        {
            result = new ReturnResult(request.RequestId, request.Isbn, ReturnStatus.NotBorrowed, $"{where} {e.Message}", null);
        }
        Log.LogInformation("{Where} Result  {RequestId}: {Status} - {Message}", where, result.RequestId, result.Status, result.Message);
        return Task.FromResult(result);
    }
}
