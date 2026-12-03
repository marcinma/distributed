using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "PUT /books/{isbn}/return" (exercise 05/ex1):
///   topic return-requests --(ReturnRequest)--> ReturnProcessor --(ReturnResult)--> topic return-results
/// Own consumer group, own offsets.
/// </summary>
public sealed class ReturnProcessor(IServiceScopeFactory scopes, IOptions<KafkaOptions> options, ILogger<ReturnProcessor> log)
    : KafkaProcessor<ReturnRequest, ReturnResult>(scopes, options, log)
{
    protected override string InputTopic => "return-requests";
    protected override string OutputTopic => "return-results";
    protected override string GroupId => "library-service-returns";

    protected override async Task<ReturnResult> HandleAsync(ReturnRequest request, IServiceProvider services, CancellationToken ct)
    {
        var store = services.GetRequiredService<BookStore>();
        Log.LogInformation("Request {RequestId}: return {Isbn}", request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);       // exercise 05/ex2: broken -> DLQ
        ReturnResult result;
        try
        {
            var book = await store.ReturnAsync(request.Isbn ?? "", ct);
            result = new ReturnResult(request.RequestId, request.Isbn, ReturnStatus.Returned, $"Returned {book.Title}", book);
        }
        catch (BookNotFoundException e)
        {
            result = new ReturnResult(request.RequestId, request.Isbn, ReturnStatus.NotFound, e.Message, null);
        }
        catch (BookNotBorrowedException e)
        {
            result = new ReturnResult(request.RequestId, request.Isbn, ReturnStatus.NotBorrowed, e.Message, null);
        }
        Log.LogInformation("Result  {RequestId}: {Status} - {Message}", result.RequestId, result.Status, result.Message);
        return result;
    }
}
