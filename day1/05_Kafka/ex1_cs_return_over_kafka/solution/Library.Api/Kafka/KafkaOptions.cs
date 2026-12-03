namespace Library.Api.Kafka;

/// <summary>
/// Section "Kafka" of the configuration. appsettings.json: localhost:9094 (from the host);
/// Docker Compose: environment variable Kafka__BootstrapServers=kafka:9092.
/// </summary>
public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9094";
}
