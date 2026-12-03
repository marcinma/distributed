namespace Library.Api.Kafka;

/// <summary>
/// Section "Kafka" of the configuration. appsettings.json: localhost:9094 (from the host);
/// Docker Compose: environment variable Kafka__BootstrapServers=kafka:9092.
/// </summary>
public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9094";

    /// <summary>Day 2 / 03: name of this instance (env Kafka__Instance), shown in logs and answers.</summary>
    public string Instance { get; set; } = Environment.MachineName;

    /// <summary>
    /// Exercise 05/ex2: what to do with a message that can never be processed (bad JSON, missing fields):
    ///   "fail"              - stop the processor (the message blocks the partition)
    ///   "ignore"            - log it and go on (the message is lost)
    ///   "dead-letter-queue" - write it to "&lt;topic&gt;-dlq" with the reason in the headers, and go on
    /// </summary>
    public string FailureStrategy { get; set; } = "dead-letter-queue";
}
