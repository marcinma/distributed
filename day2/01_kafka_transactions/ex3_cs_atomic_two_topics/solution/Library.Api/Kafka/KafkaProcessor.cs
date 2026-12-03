using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Request / reply over Kafka: reads one request, lets the subclass do the work in its own DI scope, writes the result.
///
///   topic InputTopic --(TRequest)--> HandleAsync --(TResult)--> topic OutputTopic
///
/// Day 2 / 01 ex2: EXACTLY-ONCE inside Kafka. Every message is processed in one Kafka TRANSACTION:
///
///   BeginTransaction
///     ProduceAsync(result)                       -> written to the output topic, marked "uncommitted"
///     SendOffsetsToTransaction(offset + 1)       -> the consumer offset is part of the transaction
///   CommitTransaction                            -> result visible + offset moved, atomically
///   (or AbortTransaction + Seek back             -> result invisible for read_committed, message read again)
///
/// Kafka transactions cover ONLY Kafka. The database change in HandleAsync is committed before - so it must be
/// idempotent (ProcessedRequests, ex1): the repeated message gets the stored answer.
///
/// Poison messages (bad JSON, InvalidRequestException) go to "&lt;InputTopic&gt;-dlq" in the same transaction.
/// Other errors stop the processor (the REST API keeps running).
///
/// Day 2 / 01 ex3: a result can produce records for SEVERAL topics (OutputRecords) - all in the same transaction.
///
/// One transaction per message keeps the code simple; a real service would use one transaction per batch.
/// </summary>
public abstract class KafkaProcessor<TRequest, TResult>(
    IServiceScopeFactory scopes,
    IOptions<KafkaOptions> options,
    ILogger logger) : BackgroundService
    where TRequest : class
{
    private static readonly TimeSpan TxTimeout = TimeSpan.FromSeconds(30);

    protected abstract string InputTopic { get; }
    protected abstract string OutputTopic { get; }
    /// <summary>Own consumer group per processor: separate offsets, rebalances do not stop the others.</summary>
    protected abstract string GroupId { get; }

    /// <summary>
    /// The business work: request -> result. <paramref name="services"/> = the services of this message's scope
    /// (BookStore, LibraryDbContext, ProcessedRequests - all with the same DbContext).
    /// </summary>
    protected abstract Task<TResult> HandleAsync(TRequest request, IServiceProvider services, CancellationToken ct);

    /// <summary>
    /// Day 2 / 01 ex3: the records one result produces - (topic, value), all with the key of the request.
    /// Default: the result to OutputTopic. All of them are written in the same Kafka transaction.
    /// </summary>
    protected virtual IEnumerable<(string Topic, object Value)> OutputRecords(TResult result)
    {
        yield return (OutputTopic, result!);
    }

    protected ILogger Log => logger;
    protected string BootstrapServers => options.Value.BootstrapServers;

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
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,                         // the TRANSACTION commits the offsets
            IsolationLevel = IsolationLevel.ReadCommitted     // never read results of aborted transactions
        };
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = BootstrapServers,
            // Unique per running instance and stable across restarts: a restarted instance "fences" its old self.
            TransactionalId = $"{options.Value.TransactionalIdPrefix}-{GroupId}",
            EnableIdempotence = true,                         // required for transactions (implies acks=all)
            TransactionTimeoutMs = 60_000
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
        producer.InitTransactions(TxTimeout);                 // registers the transactional id, aborts old open tx
        consumer.Subscribe(InputTopic);
        logger.LogInformation("{Topic} -> {Output}: transactional processor started (group {Group}, tx id {TxId})",
            InputTopic, OutputTopic, GroupId, producerConfig.TransactionalId);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var record = consumer.Consume(ct);
                producer.BeginTransaction();
                logger.LogInformation("Transaction start: {Topic} offset {Offset}", record.Topic, record.Offset.Value);
                try
                {
                    try
                    {
                        await ProcessAsync(record, producer, ct);
                    }
                    catch (Exception e) when (IsPoison(e) && options.Value.FailureStrategy != "fail")
                    {
                        await HandlePoisonAsync(record, e, producer, ct);
                    }

                    SimulatedCrash.ThrowOnce(options.Value.FailOnceIsbn, record.Message.Key);   // test only

                    producer.SendOffsetsToTransaction(
                        [new TopicPartitionOffset(record.TopicPartition, record.Offset + 1)],
                        consumer.ConsumerGroupMetadata, TxTimeout);
                    producer.CommitTransaction(TxTimeout);
                    logger.LogInformation("Transaction commit");
                }
                catch (SimulatedCrashException e)
                {
                    // Undo the Kafka part and read the same message again
                    producer.AbortTransaction(TxTimeout);
                    consumer.Seek(record.TopicPartitionOffset);
                    logger.LogWarning("{Reason} -> transaction aborted, the message will be read again", e.Message);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // normal shutdown (an open transaction is aborted by the broker / the next InitTransactions)
        }
        catch (Exception e)
        {
            logger.LogCritical(e, "{Topic}: processor STOPPED - the transaction was not committed", InputTopic);
            throw;
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>Messages that will fail on every try: no point in retrying them.</summary>
    private static bool IsPoison(Exception e) => e is JsonException or InvalidRequestException;

    /// <summary>"ignore" = log only; "dead-letter-queue" = same key and value into "&lt;topic&gt;-dlq" + reason headers.</summary>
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
        await producer.ProduceAsync(dlqTopic, new Message<string, string>
        {
            Key = record.Message.Key,
            Value = record.Message.Value,
            Headers = new Headers
            {
                { "dead-letter-reason", Encoding.UTF8.GetBytes(error.Message) },
                { "dead-letter-cause", Encoding.UTF8.GetBytes(error.GetType().Name) },
                { "dead-letter-topic", Encoding.UTF8.GetBytes(record.Topic) },
                { "dead-letter-partition", Encoding.UTF8.GetBytes(record.Partition.Value.ToString()) },
                { "dead-letter-offset", Encoding.UTF8.GetBytes(record.Offset.Value.ToString()) }
            }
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
            result = await HandleAsync(request, scope.ServiceProvider, ct);
        }

        foreach (var (topic, value) in OutputRecords(result))     // day 2 / 01 ex3: maybe more than one topic
        {
            await producer.ProduceAsync(topic, new Message<string, string>
            {
                Key = record.Message.Key,                     // same key (ISBN) -> same partition number
                Value = JsonSerializer.Serialize(value, value.GetType(), KafkaJson.Options)
            }, ct);
        }
    }
}
