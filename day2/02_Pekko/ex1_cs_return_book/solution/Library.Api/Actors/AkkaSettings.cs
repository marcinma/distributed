namespace Library.Api.Actors;

/// <summary>
/// Section "Akka" of the configuration (day 2 / 02). Docker Compose: Akka__Host=library-1,
/// Akka__SeedNodes__0=akka.tcp://library@library-1:4053, Akka__SeedNodes__1=akka.tcp://library@library-2:4053.
/// </summary>
public sealed class AkkaSettings
{
    /// <summary>Name under which the OTHER nodes reach this node (the Docker service name).</summary>
    public string Host { get; set; } = "localhost";

    public int Port { get; set; } = 4053;

    /// <summary>Nodes to contact when joining the cluster. The first seed node can start the cluster alone.</summary>
    public string[] SeedNodes { get; set; } = [];

    public int AskTimeoutSeconds { get; set; } = 10;
}
