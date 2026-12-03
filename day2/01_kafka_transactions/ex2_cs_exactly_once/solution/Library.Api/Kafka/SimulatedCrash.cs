namespace Library.Api.Kafka;

/// <summary>Thrown once to test the transaction (day 2 / 01 ex2). Never use this in production code.</summary>
public sealed class SimulatedCrashException(string message) : Exception(message);

/// <summary>
/// Day 2 / 01 ex2: configuration Kafka:FailOnceIsbn (env Kafka__FailOnceIsbn). The FIRST transaction that answers a
/// request for this ISBN "crashes" AFTER the result was sent and BEFORE the commit.
/// </summary>
public static class SimulatedCrash
{
    private static int _done;

    public static void ThrowOnce(string? failOnceIsbn, string? isbn)
    {
        if (!string.IsNullOrEmpty(failOnceIsbn) && failOnceIsbn == isbn && Interlocked.Exchange(ref _done, 1) == 0)
        {
            throw new SimulatedCrashException($"Simulated crash BEFORE commit (isbn {isbn})");
        }
    }
}
