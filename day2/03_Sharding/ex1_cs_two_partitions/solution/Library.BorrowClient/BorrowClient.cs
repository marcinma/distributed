using System.Text.Json;
using Confluent.Kafka;

namespace Library.BorrowClient;

/// <summary>
/// Request / reply over two Kafka topics (C# version of the Java BorrowClient):
///
///   BorrowAsync() --(BorrowRequest, key = isbn)--> topic borrow-requests
///   wait          <--(BorrowResult)--             topic borrow-results
///
/// The results topic is shared by all clients, so every client sees every result.
/// The requestId (correlation id) tells which result belongs to which request.
///
/// "Subscribed before sending": we ASSIGN all partitions of borrow-results at their CURRENT end offsets
/// before the request is sent. So the answer cannot be missed, and no consumer group is needed
/// (a short-lived CLI should not leave consumer groups behind).
/// </summary>
public sealed class BorrowClient(string bootstrapServers) : IDisposable
{
    private const string RequestTopic = "borrow-requests";
    private const string ResultTopic = "borrow-results";

    private readonly IProducer<string, string> _producer = new ProducerBuilder<string, string>(
        new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = Acks.All,
            // Day 2 / 03: same partition for a key as Java producers (murmur2). librdkafka's default
            // (consistent_random = CRC32) would put many ISBNs on another partition than a Java client does.
            Partitioner = Partitioner.Murmur2Random
        }).Build();

    private readonly IConsumer<string, string> _consumer = new ConsumerBuilder<string, string>(
        new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "borrow-client-unused",                 // required by the library, never committed
            EnableAutoCommit = false
        }).Build();

    /// <exception cref="TimeoutException">no matching result in time (is the library service running?)</exception>
    public async Task<BorrowResult> BorrowAsync(string isbn, TimeSpan timeout)
    {
        // 1. Read borrow-results from its current end: assign every partition at its high watermark.
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build())
        {
            var topic = admin.GetMetadata(ResultTopic, timeout).Topics.Single();
            var start = topic.Partitions.Select(p =>
            {
                var tp = new TopicPartition(ResultTopic, p.PartitionId);
                return new TopicPartitionOffset(tp, _consumer.QueryWatermarkOffsets(tp, timeout).High);
            }).ToList();
            _consumer.Assign(start);
        }

        // 2. Send the request; wait until the broker confirmed the write.
        var requestId = Guid.NewGuid().ToString();
        Console.WriteLine($"Send request {requestId}: borrow {isbn}");
        await _producer.ProduceAsync(RequestTopic, new Message<string, string>
        {
            Key = isbn,
            Value = JsonSerializer.Serialize(new BorrowRequest(requestId, isbn), KafkaJson.Options)
        });

        // 3. Wait for OUR result; ignore the results of other clients.
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var record = _consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (record?.Message?.Value is null)
            {
                continue;
            }
            var result = JsonSerializer.Deserialize<BorrowResult>(record.Message.Value, KafkaJson.Options);
            if (result?.RequestId == requestId)
            {
                return result;
            }
        }
        throw new TimeoutException($"No answer within {timeout.TotalSeconds} s");
    }

    public void Dispose()
    {
        _consumer.Close();
        _consumer.Dispose();
        _producer.Dispose();
    }
}
