package com.example.library;

import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.javadsl.Adapter;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.Cluster;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.Entity;

import java.util.Objects;

/**
 * Starts one library node:
 *   1. actor system "library" (a cluster node, see application.conf)
 *   2. Cluster Sharding for BookActor (one actor per ISBN) and MemberActor (one per member, exercise 02/ex3)
 *   3. the Kafka stream, as soon as this node is a cluster member ("Up")
 */
public final class LibraryMain {

    /** Node name for the logs (library-1 / library-2 in Docker Compose). */
    static final String NODE = Objects.requireNonNullElse(System.getenv("PEKKO_HOST"), "local");

    private LibraryMain() {
    }

    public static void main(String[] args) {
        ActorSystem<Void> system = ActorSystem.create(Behaviors.empty(), "library");

        ClusterSharding sharding = ClusterSharding.get(system);
        sharding.init(Entity.of(BookActor.TYPE_KEY, entityContext -> BookActor.create(entityContext.getEntityId())));
        // Exercise 02/ex3: second sharded, event-sourced entity type
        sharding.init(Entity.of(MemberActor.TYPE_KEY, entityContext -> MemberActor.create(entityContext.getEntityId())));

        // Read from Kafka only after the node has joined the cluster; before that, sharding cannot route messages.
        Cluster.get(Adapter.toClassic(system)).registerOnMemberUp(() -> BorrowStream.start(system, sharding));
    }
}
