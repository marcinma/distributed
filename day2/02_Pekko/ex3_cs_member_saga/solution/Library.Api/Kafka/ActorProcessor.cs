using Akka.Actor;
using Akka.Cluster;
using Akka.Hosting;
using Library.Api.Actors;
using Microsoft.Extensions.Options;

namespace Library.Api.Kafka;

/// <summary>
/// Day 2 / 02: a Kafka processor that asks the sharded BookActor instead of the database BookStore.
///
///   Kafka request --(this node)--> Ask BookActor(isbn) --sharding--> node that owns the ISBN --> reply --> Kafka result
///
/// All nodes use the same consumer group, so Kafka splits the partitions between them. A request can be read on
/// library-1 while its BookActor lives on library-2 - sharding handles that (like the Pekko BorrowStream).
/// </summary>
public abstract class ActorProcessor<TRequest, TResult>(
    IServiceScopeFactory scopes,
    IOptions<KafkaOptions> options,
    IRequiredActor<BookActor> books,
    IRequiredActor<MemberActor> members,
    AkkaSettings akka,
    IServiceProvider services,
    ILogger logger)
    : KafkaProcessor<TRequest, TResult>(scopes, options, logger)
    where TRequest : class
{
    private IActorRef? _region;
    private IActorRef? _memberRegion;

    /// <summary>The shard region of BookActor: send to it, it routes to the right node.</summary>
    protected IActorRef Books => _region ?? throw new InvalidOperationException("Not started yet");

    /// <summary>Exercise 02/ex3: the shard region of MemberActor.</summary>
    protected IActorRef Members => _memberRegion ?? throw new InvalidOperationException("Not started yet");

    protected TimeSpan AskTimeout => TimeSpan.FromSeconds(akka.AskTimeoutSeconds);

    /// <summary>Read from Kafka only after this node joined the cluster; before that, sharding cannot route.</summary>
    protected override async Task BeforeConsumeAsync(CancellationToken ct)
    {
        _region = await books.GetAsync(ct);                   // waits until Akka.Hosting started the shard region
        _memberRegion = await members.GetAsync(ct);
        var system = services.GetRequiredService<ActorSystem>();
        var up = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Cluster.Get(system).RegisterOnMemberUp(() => up.TrySetResult());
        await up.Task.WaitAsync(ct);
        logger.LogInformation("{Topic}: cluster member Up on {Address} - start reading", InputTopic,
            Cluster.Get(system).SelfAddress);
    }
}
