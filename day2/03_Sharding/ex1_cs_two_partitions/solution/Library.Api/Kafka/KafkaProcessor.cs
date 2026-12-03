using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Request / reply over Kafka (exercise 05/ex1): reads one request, lets the subclass do the work with a
/// <see cref="BookStore"/> of its own scope, and writes one result. C# version of
/// <c>@Incoming("...-requests") @Outgoing("...-results")</c> in Quarkus.
///
///   topic InputTopic --(TRequest)--> HandleAsync --(TResult)--> topic OutputTopic
///
/// At-least-once: the offset of a request is stored only AFTER its result was written (acks=all).
/// Auto-commit then commits the stored offsets every 5 s. A crash between "result written" and "offset
/// committed" means the request is handled again after the restart.
///
/// An exception stops this processor (like the Quarkus failure strategy "fail"); the REST API keeps running.
///
/// Exercise 05/ex2: a POISON message (bad JSON, InvalidRequestException) is handled by Kafka:FailureStrategy -
/// by default it goes to the dead letter queue "&lt;InputTopic&gt;-dlq" and the processor goes on.
/// Other errors (database down, ...) still stop the processor: they are temporary, the message is fine,
/// and it must not be lost or overtaken by later messages of the same book.
/// </summary>
public abstract class KafkaProcessor<TRequest, TResult>(
    IServiceScopeFactory scopes,
    IOptions<KafkaOptions> options,
    ILogger logger) : BackgroundService
    where TRequest : class
{
    protected abstract string InputTopic { get; }
    protected abstract string OutputTopic { get; }
    /// <summary>Own consumer group per processor: separate offsets, rebalances do not stop the others.</summary>
    protected abstract string GroupId { get; }

    /// <summary>
    /// The business work: request -> result. Day 2 / 03: also the Kafka record (partition, offset) and the services of
    /// this message's scope, instead of only the database BookStore.
    /// </summary>
    protected abstract Task<TResult> HandleAsync(TRequest request, ConsumeResult<string, string> record,
        IServiceProvider services, CancellationToken ct);

    protected ILogger Log => logger;
    protected string BootstrapServers => options.Value.BootstrapServers;

    /// <summary>Day 2 / 03: "[library-1, partition 0]" - who handled the message.</summary>
    protected string Where(ConsumeResult<string, string> record) =>
        $"[{options.Value.Instance}, partition {record.Partition.Value}]";

    // Consume() blocks a thread: run the loop on its own thread, not on the start-up thread.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => RunAsync(stoppingToken), stoppingToken,
            TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken ct)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,      // first start of the group: read from the beginning
            EnableAutoCommit = true,                          // commits the STORED offsets in the background ...
            EnableAutoOffsetStore = false                     // ... and we store an offset only after the result
        };
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = BootstrapServers,
            Acks = Acks.All,                                  // the result is safe in Kafka before we go on
            // Day 2 / 03: the SAME partitioner as Java producers (murmur2). librdkafka's default is
            // consistent_random (CRC32) - a C# and a Java producer would put the same key on DIFFERENT partitions.
            Partitioner = Partitioner.Murmur2Random
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
        consumer.Subscribe(InputTopic);
        logger.LogInformation("{Topic} -> {Output}: processor started (group {Group})", InputTopic, OutputTopic, GroupId);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var record = consumer.Consume(ct);
                try
                {
                    await ProcessAsync(record, producer, ct);
                }
                catch (Exception e) when (IsPoison(e) && options.Value.FailureStrategy != "fail")
                {
                    await HandlePoisonAsync(record, e, producer, ct);       // exercise 05/ex2
                }
                consumer.StoreOffset(record);                 // done: may be committed now
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // normal shutdown
        }
        catch (Exception e)
        {
            logger.LogCritical(e, "{Topic}: processor STOPPED - the offset of the failed message is not committed", InputTopic);
            throw;
        }
        finally
        {
            consumer.Close();                                 // commits stored offsets, leaves the group
        }
    }

    /// <summary>Messages that will fail on every try: no point in retrying them (exercise 05/ex2).</summary>
    private static bool IsPoison(Exception e) => e is JsonException or InvalidRequestException;

    /// <summary>
    /// Exercise 05/ex2: "ignore" = log only; "dead-letter-queue" = same key and value into "&lt;topic&gt;-dlq",
    /// plus headers with the reason and the origin (topic, partition, offset), like SmallRye Reactive Messaging.
    /// </summary>
    private async Task HandlePoisonAsync(ConsumeResult<string, string> record, Exception error,
        IProducer<string, string> producer, CancellationToken ct)
    {
        if (options.Value.FailureStrategy != "dead-letter-queue")
        {
            logger.LogWarning("{Topic}: IGNORED broken message at offset {Offset}: {Reason}",
                record.Topic, record.Offset.Value, error.Message);
            return;
        }

        var dlqTopic = InputTopic + "-dlq";
        var headers = new Headers
        {
            { "dead-letter-reason", Encoding.UTF8.GetBytes(error.Message) },
            { "dead-letter-cause", Encoding.UTF8.GetBytes(error.GetType().Name) },
            { "dead-letter-topic", Encoding.UTF8.GetBytes(record.Topic) },
            { "dead-letter-partition", Encoding.UTF8.GetBytes(record.Partition.Value.ToString()) },
            { "dead-letter-offset", Encoding.UTF8.GetBytes(record.Offset.Value.ToString()) }
        };
        await producer.ProduceAsync(dlqTopic, new Message<string, string>
        {
            Key = record.Message.Key,
            Value = record.Message.Value,                      // unchanged: it can be fixed and replayed later
            Headers = headers
        }, ct);
        logger.LogWarning("{Topic}: broken message at offset {Offset} -> {Dlq}: {Reason}",
            record.Topic, record.Offset.Value, dlqTopic, error.Message);
    }

    /// <summary>One message: JSON -> request -> HandleAsync -> result JSON -> output topic (same key).</summary>
    protected virtual async Task ProcessAsync(ConsumeResult<string, string> record, IProducer<string, string> producer,
        CancellationToken ct)
    {
        var request = JsonSerializer.Deserialize<TRequest>(record.Message.Value, KafkaJson.Options)
                      ?? throw new JsonException("Empty message");

        TResult result;
        await using (var scope = scopes.CreateAsyncScope())
        {
            result = await HandleAsync(request, record, scope.ServiceProvider, ct);
        }

        await producer.ProduceAsync(OutputTopic, new Message<string, string>
        {
            Key = record.Message.Key,                         // same key (ISBN) -> same partition number
            Value = JsonSerializer.Serialize(result, KafkaJson.Options)
        }, ct);
    }
}
