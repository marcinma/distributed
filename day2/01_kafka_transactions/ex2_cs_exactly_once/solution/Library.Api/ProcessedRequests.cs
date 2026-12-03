using System.Text.Json;
using Library.Api.Kafka;
using Microsoft.EntityFrameworkCore;

namespace Library.Api;

/// <summary>
/// Idempotent consumer (day 2 / 01 ex1): remembers the answer per request id in PostgreSQL.
/// Scoped, uses the request's LibraryDbContext - so it takes part in the transaction of the processor.
///
/// The Java version keeps the last 1000 ids in memory (LRU map) and loses them on a restart.
/// The C# library has a database already, so it stores them durably (the Java solution's answer to question 1).
/// </summary>
public sealed class ProcessedRequests(LibraryDbContext db)
{
    /// <summary>The stored answer for this request id, or default if the request is new.</summary>
    public async Task<T?> FindAsync<T>(string requestId, CancellationToken ct)
    {
        var row = await db.ProcessedRequests.AsNoTracking().FirstOrDefaultAsync(r => r.RequestId == requestId, ct);
        return row is null ? default : JsonSerializer.Deserialize<T>(row.ResultJson, KafkaJson.Options);
    }

    /// <summary>Remembers the answer. Call it inside the transaction that changed the book.</summary>
    public async Task AddAsync<T>(string requestId, string operation, T result, CancellationToken ct)
    {
        db.ProcessedRequests.Add(new ProcessedRequestEntity
        {
            RequestId = requestId,
            Operation = operation,
            ResultJson = JsonSerializer.Serialize(result, KafkaJson.Options),
            ProcessedAt = DateTimeOffset.UtcNow
        });
        await db.SaveChangesAsync(ct);
    }
}
