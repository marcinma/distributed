using Akka.Actor;
using Akka.Cluster.Hosting;
using Akka.Cluster.Sharding;
using Akka.Hosting;
using Akka.Persistence.Sql.Hosting;
using Akka.Remote.Hosting;
using LinqToDB;

namespace Library.Api.Actors;

/// <summary>
/// Day 2 / 02: the Akka.NET actor system "library" of this node (C# twin of LibraryMain + application.conf in Pekko):
///   1. remoting + cluster (seed nodes from the configuration)
///   2. event journal + snapshots in PostgreSQL (Akka.Persistence.Sql; tables are created at start-up)
///   3. Cluster Sharding for BookActor (one actor per ISBN in the whole cluster) and MemberActor (exercise 02/ex3)
/// </summary>
public static class AkkaSetup
{
    public const string SystemName = "library";

    public static IServiceCollection AddLibraryActors(this IServiceCollection services, IConfiguration configuration)
    {
        var settings = configuration.GetSection("Akka").Get<AkkaSettings>() ?? new AkkaSettings();
        var connectionString = configuration.GetConnectionString("Library")
                               ?? throw new InvalidOperationException("Connection string 'Library' is missing");
        services.AddSingleton(settings);

        return services.AddAkka(SystemName, (builder, _) =>
        {
            builder
                // Listen on all interfaces; the other nodes reach us under settings.Host (Docker service name)
                .WithRemoting(new RemoteOptions
                {
                    HostName = "0.0.0.0",
                    PublicHostName = settings.Host,
                    Port = settings.Port
                })
                .WithClustering(new ClusterOptions { SeedNodes = settings.SeedNodes })
                // Journal and snapshot store in the library database (Linq2Db provider name for PostgreSQL)
                .WithSqlPersistence(connectionString, ProviderName.PostgreSQL15)
                .WithShardRegion<BookActor>(
                    BookActor.TypeName,
                    isbn => Props.Create(() => new BookActor(isbn)),
                    new BookMessageExtractor(),
                    new ShardOptions())
                // Exercise 02/ex3: one MemberActor per member in the whole cluster
                .WithShardRegion<MemberActor>(
                    MemberActor.TypeName,
                    memberId => Props.Create(() => new MemberActor(memberId)),
                    new MemberMessageExtractor(),
                    new ShardOptions());
        });
    }
}
