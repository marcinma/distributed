using Microsoft.EntityFrameworkCore;
using Npgsql;
using Polly;
using Polly.CircuitBreaker;
using Polly.Registry;
using Polly.Retry;
using Polly.Timeout;

namespace Library.Api;

/// <summary>
/// Exercise 04/ex3: resilience for the database calls (Polly v8 via Microsoft.Extensions.Resilience).
///
///   Retry( CircuitBreaker( Timeout( database call ) ) )        - the fallback is the catch block of the endpoint
///
/// Two pipelines, each with its own circuit breaker:
///   db-read  - GET /books (timeout 2 s)
///   db-write - POST /books, borrow, return (timeout 3 s)
///
/// Only DATABASE problems count as failures (see IsDatabaseProblem). Business results (404, 409) are exceptions
/// of our own (BookNotFoundException, ...) - they are not retried and do not open the circuit.
/// </summary>
public sealed class DbResilience(ResiliencePipelineProvider<string> pipelines)
{
    public const string ReadPipeline = "db-read";
    public const string WritePipeline = "db-write";
    public const string RetryAfterSeconds = "10";

    private static readonly Dictionary<string, CircuitBreakerStateProvider> States = new()
    {
        [ReadPipeline] = new CircuitBreakerStateProvider(),
        [WritePipeline] = new CircuitBreakerStateProvider()
    };

    /// <summary>Last list read from the database by GET /books (null = nothing read yet). Used by its fallback.</summary>
    public volatile List<Book>? LastBooksFromDb;

    public ResiliencePipeline Read => pipelines.GetPipeline(ReadPipeline);
    public ResiliencePipeline Write => pipelines.GetPipeline(WritePipeline);

    /// <summary>CLOSED, OPEN, HALF_OPEN (same names as in Java).</summary>
    public static string State(string pipeline) => States[pipeline].CircuitState switch
    {
        CircuitState.Closed => "CLOSED",
        CircuitState.Open => "OPEN",
        CircuitState.HalfOpen => "HALF_OPEN",
        var other => other.ToString().ToUpperInvariant()
    };

    /// <summary>
    /// Failures that mean "the database is slow or not reachable". NOT: our business exceptions, a unique
    /// violation (already mapped to 409 in BookStore), or an open circuit (BrokenCircuitException: no retry).
    /// </summary>
    public static bool IsDatabaseProblem(Exception e) => e switch
    {
        TimeoutRejectedException => true,                              // Polly timeout
        NpgsqlException => true,                                       // connection refused, broken, pool timeout ...
        DbUpdateException { InnerException: NpgsqlException } => true, // the same, from SaveChangesAsync
        InvalidOperationException { InnerException: NpgsqlException } => true,
        TimeoutException => true,
        _ => false
    };

    /// <summary>Configures one pipeline. Called by AddResiliencePipeline in Program.cs.</summary>
    public static void Configure(ResiliencePipelineBuilder builder, string name, TimeSpan timeout, ILogger log)
    {
        builder
            // Outer: 3 attempts in total. No retry while the circuit is OPEN (that would only waste time).
            .AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = 2,
                Delay = TimeSpan.FromMilliseconds(300),
                BackoffType = DelayBackoffType.Constant,
                ShouldHandle = new PredicateBuilder().Handle<Exception>(IsDatabaseProblem),
                OnRetry = args =>
                {
                    log.LogWarning("{Pipeline}: retry {Attempt} after {Error}", name, args.AttemptNumber + 1,
                        args.Outcome.Exception?.GetType().Name);
                    return default;
                }
            })
            // Middle: at least 4 calls in 30 s and 50% failed -> OPEN for 10 s
            .AddCircuitBreaker(new CircuitBreakerStrategyOptions
            {
                FailureRatio = 0.5,
                MinimumThroughput = 4,
                SamplingDuration = TimeSpan.FromSeconds(30),
                BreakDuration = TimeSpan.FromSeconds(10),
                ShouldHandle = new PredicateBuilder().Handle<Exception>(IsDatabaseProblem),
                StateProvider = States[name],
                OnOpened = _ => { log.LogWarning("{Pipeline}: circuit OPEN", name); return default; },
                OnHalfOpened = _ => { log.LogInformation("{Pipeline}: circuit HALF_OPEN", name); return default; },
                OnClosed = _ => { log.LogInformation("{Pipeline}: circuit CLOSED", name); return default; }
            })
            // Inner: stop waiting. Polly cancels the CancellationToken; EF Core / Npgsql stop the call.
            .AddTimeout(timeout);
    }
}
