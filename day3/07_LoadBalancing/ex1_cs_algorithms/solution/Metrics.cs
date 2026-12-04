namespace Library;

/// <summary>JSON body of GET /metrics, e.g. {"instance":"library1","memory":120,"hits":12,"resetInSeconds":95}.</summary>
public sealed record MetricsSnapshot(string Instance, long Memory, long Hits, long ResetInSeconds);

/// <summary>
/// Simulated "memory" metric of this library instance.
///
/// Every GET /books adds <see cref="MemoryPerHit"/> to the memory value.
/// Every 3 minutes (counted from the start of this instance) the value goes back to 0 (see <see cref="MetricsReset"/>).
/// The load balancer reads it from GET /metrics and (algorithm "memory") sends traffic to the lowest value.
/// </summary>
public sealed class Metrics(IConfiguration config, ILogger<Metrics> log)
{
    /// <summary>Memory units added per GET /books call.</summary>
    public const long MemoryPerHit = 10;

    /// <summary>Reset period.</summary>
    public static readonly TimeSpan ResetPeriod = TimeSpan.FromMinutes(3);

    private long _hits;
    private long _lastResetTicks = DateTime.UtcNow.Ticks;

    /// <summary>Instance name (env LIBRARY_NAME), shown in /metrics and in the X-Instance header.</summary>
    public string InstanceName { get; } = config["LIBRARY_NAME"] ?? "library";

    /// <summary>Called on every GET /books.</summary>
    public void RecordHit() => Interlocked.Increment(ref _hits);

    public void Reset()
    {
        var old = Interlocked.Exchange(ref _hits, 0);
        Interlocked.Exchange(ref _lastResetTicks, DateTime.UtcNow.Ticks);
        log.LogInformation("{Instance}: metrics reset (hits {Hits} -> 0, memory {Memory} -> 0)",
            InstanceName, old, old * MemoryPerHit);
    }

    public MetricsSnapshot Snapshot()
    {
        var hits = Interlocked.Read(ref _hits);
        var sinceReset = DateTime.UtcNow - new DateTime(Interlocked.Read(ref _lastResetTicks), DateTimeKind.Utc);
        var resetIn = Math.Max(0, (long)(ResetPeriod - sinceReset).TotalSeconds);
        return new MetricsSnapshot(InstanceName, hits * MemoryPerHit, hits, resetIn);
    }
}

/// <summary>Resets the metric every 3 minutes; the first reset 3 minutes after the start.</summary>
public sealed class MetricsReset(Metrics metrics) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Metrics.ResetPeriod);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                metrics.Reset();
            }
        }
        catch (OperationCanceledException)
        {
            // application stops
        }
    }
}
