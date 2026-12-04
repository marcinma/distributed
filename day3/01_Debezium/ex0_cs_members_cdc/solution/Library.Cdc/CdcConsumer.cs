using Confluent.Kafka;

namespace Library.Cdc;

/// <summary>
/// Reads change events of one or more topics FROM THE BEGINNING on every start (like the Spark examples with a new
/// checkpoint directory): a new consumer group per run, no offset commits. Runs until Ctrl+C.
/// </summary>
public static class CdcConsumer
{
    public static void Run(string bootstrapServers, string name, IEnumerable<string> topics,
        Action<ChangeEvent> onEvent, CancellationToken ct)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = $"{name}-{Guid.NewGuid():N}",          // new group = no stored offsets = from the beginning
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topics);
        Console.WriteLine($"== {name}: reading {string.Join(", ", topics)} from the beginning (Ctrl+C to stop)");
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var record = consumer.Consume(ct);
                var change = ChangeEvent.Parse(record.Message.Key, record.Message.Value,
                    record.Partition.Value, record.Offset.Value);
                if (change is not null)
                {
                    onEvent(change);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Ctrl+C
        }
        finally
        {
            consumer.Close();
        }
    }
}
