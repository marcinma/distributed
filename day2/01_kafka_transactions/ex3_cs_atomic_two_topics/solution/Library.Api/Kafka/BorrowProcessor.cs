using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Kafka version of "PUT /books/{isbn}/borrow":
///   topic borrow-requests --(BorrowRequest)--> BorrowProcessor --(BorrowResult)--> topic borrow-results
///                                                              --(BookEvent)----> topic book-events   (day 2 / 01 ex3)
///
/// Idempotent consumer (ex1): a known request id gets the SAME outcome again; BookStore is not called.
/// Day 2 / 01 ex3: the stored outcome contains the answer AND the event, so a repeated message (after an abort)
/// produces exactly the same records. Both are written in one Kafka transaction (KafkaProcessor).
/// </summary>
public sealed class BorrowProcessor(IServiceScopeFactory scopes, IOptions<KafkaOptions> options, ILogger<BorrowProcessor> log)
    : KafkaProcessor<BorrowRequest, BorrowOutcome>(scopes, options, log)
{
    public const string EventTopic = "book-events";

    protected override string InputTopic => "borrow-requests";
    protected override string OutputTopic => "borrow-results";
    protected override string GroupId => "library-service-borrows";

    /// <summary>Answer -> borrow-results, event (only for a new borrow) -> book-events.</summary>
    protected override IEnumerable<(string Topic, object Value)> OutputRecords(BorrowOutcome outcome)
    {
        yield return (OutputTopic, outcome.Result);
        if (outcome.Event is not null)
        {
            yield return (EventTopic, outcome.Event);
        }
    }

    protected override async Task<BorrowOutcome> HandleAsync(BorrowRequest request, IServiceProvider services, CancellationToken ct)
    {
        Log.LogInformation("Request {RequestId}: borrow {Isbn}", request.RequestId, request.Isbn);
        RequestValidator.Check(request.RequestId, request.Isbn);       // broken -> DLQ

        var db = services.GetRequiredService<LibraryDbContext>();
        var processed = services.GetRequiredService<ProcessedRequests>();
        var store = services.GetRequiredService<BookStore>();

        await using var tx = await db.Database.BeginTransactionAsync(ct);

        if (await processed.FindAsync<BorrowOutcome>(request.RequestId!, ct) is { } known)
        {
            Log.LogWarning("Request {RequestId}: DUPLICATE, same outcome again ({Status}, event {EventId})",
                request.RequestId, known.Result.Status, known.Event?.EventId ?? "-");
            return known;
        }

        BorrowOutcome outcome;
        try
        {
            var book = await store.BorrowAsync(request.Isbn!, ct);
            var result = new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.Borrowed, $"Borrowed {book.Title}", book);
            var bookEvent = new BookEvent(
                EventId: $"borrowed-{request.RequestId}",           // the same for every processing of this request
                RequestId: request.RequestId!,
                Isbn: book.Isbn,
                Type: "BOOK_BORROWED",
                Title: book.Title,
                At: DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            outcome = new BorrowOutcome(result, bookEvent);
        }
        catch (BookNotFoundException e)
        {
            outcome = new BorrowOutcome(new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.NotFound, e.Message, null), null);
        }
        catch (BookAlreadyBorrowedException e)
        {
            outcome = new BorrowOutcome(new BorrowResult(request.RequestId, request.Isbn, BorrowStatus.AlreadyBorrowed, e.Message, null), null);
        }

        await processed.AddAsync(request.RequestId!, "borrow", outcome, ct);   // answer AND event
        await tx.CommitAsync(ct);

        Log.LogInformation("Result  {RequestId}: {Status} - {Message}", request.RequestId, outcome.Result.Status, outcome.Result.Message);
        return outcome;
    }
}
