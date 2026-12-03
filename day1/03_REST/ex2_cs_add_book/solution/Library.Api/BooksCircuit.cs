using Polly;
using Polly.CircuitBreaker;
using Polly.Fallback;

namespace Library.Api;

/// <summary>
/// GET /books_circuit: the book list behind a circuit breaker with a fallback (Polly v8),
/// like @CircuitBreaker + @Fallback in the Java example.
///
///   fail=true  -> always a simulated error, fail=false -> never, no parameter -> about 50% errors
///   The circuit opens when at least 66% of the calls fail (at least 3 calls within 30 s),
///   stays open for 5 s, then lets ONE trial call through (half-open).
///   On an error or while the circuit is open, the fallback returns the last good list.
///
/// Difference to MicroProfile: Polly has no "successThreshold" - one good trial call closes the circuit.
/// </summary>
public sealed class BooksCircuit
{
    /// <summary>Set by the fallback, read by the endpoint (header X-Fallback).</summary>
    private static readonly ResiliencePropertyKey<bool> UsedFallback = new("library.used-fallback");

    private readonly BookStore _store;
    private readonly CircuitBreakerStateProvider _state = new();
    private readonly ResiliencePipeline<List<Book>> _pipeline;

    /// <summary>Last successful result. The fallback returns this copy.</summary>
    private volatile List<Book> _lastGoodBooks = [];

    public BooksCircuit(BookStore store, ILogger<BooksCircuit> log)
    {
        _store = store;
        _pipeline = new ResiliencePipelineBuilder<List<Book>>()
            // Outer strategy: runs when the inner part throws - also BrokenCircuitException (circuit open)
            .AddFallback(new FallbackStrategyOptions<List<Book>>
            {
                ShouldHandle = new PredicateBuilder<List<Book>>().Handle<Exception>(),
                FallbackAction = args =>
                {
                    args.Context.Properties.Set(UsedFallback, true);
                    return Outcome.FromResultAsValueTask(_lastGoodBooks);
                }
            })
            // Inner strategy: counts failures, opens / half-opens / closes the circuit
            .AddCircuitBreaker(new CircuitBreakerStrategyOptions<List<Book>>
            {
                FailureRatio = 0.66,
                MinimumThroughput = 3,
                SamplingDuration = TimeSpan.FromSeconds(30),
                BreakDuration = TimeSpan.FromSeconds(5),
                ShouldHandle = new PredicateBuilder<List<Book>>().Handle<InvalidOperationException>(),
                StateProvider = _state,
                OnOpened = _ => { log.LogWarning("books-circuit OPEN"); return default; },
                OnHalfOpened = _ => { log.LogInformation("books-circuit HALF_OPEN"); return default; },
                OnClosed = _ => { log.LogInformation("books-circuit CLOSED"); return default; }
            })
            .Build();
    }

    /// <summary>CLOSED, OPEN, HALF_OPEN (same names as in the Java version).</summary>
    public string State => _state.CircuitState switch
    {
        CircuitState.Closed => "CLOSED",
        CircuitState.Open => "OPEN",
        CircuitState.HalfOpen => "HALF_OPEN",
        _ => _state.CircuitState.ToString().ToUpperInvariant()
    };

    public async Task<(List<Book> Books, bool Fallback)> ListAsync(bool? fail, CancellationToken ct)
    {
        var context = ResilienceContextPool.Shared.Get(ct);
        try
        {
            var books = await _pipeline.ExecuteAsync(static (_, state) =>
            {
                var (self, fail) = state;
                // fail == null -> random failure (about 50%), like an unstable downstream dependency
                var shouldFail = fail ?? Random.Shared.Next(2) == 0;
                if (shouldFail)
                {
                    throw new InvalidOperationException($"Simulated failure (fail={fail})");
                }
                var list = self._store.List();
                self._lastGoodBooks = list;
                return ValueTask.FromResult(list);
            }, context, (this, fail));

            return (books, context.Properties.TryGetValue(UsedFallback, out var used) && used);
        }
        finally
        {
            ResilienceContextPool.Shared.Return(context);
        }
    }
}
