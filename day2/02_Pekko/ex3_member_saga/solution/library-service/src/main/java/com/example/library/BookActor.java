package com.example.library;

import com.example.library.BorrowResult.Status;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityTypeKey;
import org.apache.pekko.persistence.typed.PersistenceId;
import org.apache.pekko.persistence.typed.javadsl.CommandHandler;
import org.apache.pekko.persistence.typed.javadsl.Effect;
import org.apache.pekko.persistence.typed.javadsl.EventHandler;
import org.apache.pekko.persistence.typed.javadsl.EventSourcedBehavior;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * One actor per book (entity id = ISBN), sharded and event sourced.
 *
 * Exercise 02/ex1: commands Borrow and Return, events BookBorrowed and BookReturned.
 *
 * Exercise 02/ex2 – idempotent commands: Kafka delivers at least once. If a request is delivered again
 * (crash before the offset commit, client retry), the actor must not change the book a second time and
 * must give the SAME answer. The events now carry the requestId, and the state keeps the last
 * RECENT_LIMIT request ids with their answers. Because this list is part of the event-sourced state,
 * it survives restarts and moves with the actor to another node.
 */
public class BookActor extends EventSourcedBehavior<BookActor.Command, BookActor.Event, BookActor.State> {

    public static final EntityTypeKey<Command> TYPE_KEY = EntityTypeKey.create(Command.class, "Book");

    /** How many handled request ids each book remembers. */
    static final int RECENT_LIMIT = 20;

    // ---- Protocol -------------------------------------------------------------------------------------------

    public interface Command extends CborSerializable {
    }

    public record Borrow(String requestId, ActorRef<Reply> replyTo) implements Command {
    }

    public record Return(String requestId, ActorRef<Reply> replyTo) implements Command {
    }

    /** Answer to Borrow and Return. */
    public record Reply(Status status, String message, String title) implements CborSerializable {
    }

    // ---- Events and state -----------------------------------------------------------------------------------

    public interface Event extends CborSerializable {
    }

    /**
     * Exercise 02/ex2: new field requestId. Events stored by older versions have no such field;
     * Jackson then sets it to null (adding a field is a compatible change).
     */
    public record BookBorrowed(String isbn, String requestId) implements Event {
    }

    public record BookReturned(String isbn, String requestId) implements Event {
    }

    /** A request that changed this book, and the answer it got. */
    public record Handled(String requestId, Status status) implements CborSerializable {
    }

    /** State in memory, rebuilt from the events: borrowed flag + the last handled requests. */
    public record State(boolean borrowed, List<Handled> recent) implements CborSerializable {

        Optional<Handled> find(String requestId) {
            return requestId == null ? Optional.empty()
                    : recent.stream().filter(h -> requestId.equals(h.requestId())).findFirst();
        }

        /** New state with this request added (oldest dropped when the list is full). */
        State with(boolean borrowedNow, String requestId, Status status) {
            List<Handled> list = new ArrayList<>(recent);
            if (requestId != null) {
                list.add(new Handled(requestId, status));
                while (list.size() > RECENT_LIMIT) {
                    list.remove(0);
                }
            }
            return new State(borrowedNow, List.copyOf(list));
        }
    }

    // ---- Behavior -------------------------------------------------------------------------------------------

    private final ActorContext<Command> context;
    private final String isbn;
    private final String title;   // null = unknown ISBN

    public static Behavior<Command> create(String isbn) {
        return Behaviors.setup(context -> new BookActor(context, isbn));
    }

    private BookActor(ActorContext<Command> context, String isbn) {
        super(PersistenceId.of(TYPE_KEY.name(), isbn));
        this.context = context;
        this.isbn = isbn;
        this.title = Catalog.title(isbn);
        context.getLog().info("BookActor {} started on {}", isbn, LibraryMain.NODE);
    }

    @Override
    public State emptyState() {
        return new State(false, List.of());
    }

    @Override
    public CommandHandler<Command, Event, State> commandHandler() {
        return newCommandHandlerBuilder()
                .forAnyState()
                .onCommand(Borrow.class, this::onBorrow)
                .onCommand(Return.class, this::onReturn)
                .build();
    }

    private Effect<Event, State> onBorrow(State state, Borrow command) {
        Optional<Effect<Event, State>> duplicate = replyAgain(state, command.requestId(), command.replyTo());
        if (duplicate.isPresent()) {
            return duplicate.get();
        }
        if (title == null) {
            log(command.requestId(), "borrow", Status.NOT_FOUND);
            return Effect().reply(command.replyTo(), new Reply(Status.NOT_FOUND, "No book with ISBN " + isbn, null));
        }
        if (state.borrowed()) {
            log(command.requestId(), "borrow", Status.ALREADY_BORROWED);
            return Effect().reply(command.replyTo(),
                    new Reply(Status.ALREADY_BORROWED, "Book " + isbn + " (" + title + ") is already borrowed", title));
        }
        log(command.requestId(), "borrow", Status.BORROWED);
        return Effect()
                .persist(new BookBorrowed(isbn, command.requestId()))
                .thenReply(command.replyTo(), newState -> reply(Status.BORROWED));
    }

    private Effect<Event, State> onReturn(State state, Return command) {
        Optional<Effect<Event, State>> duplicate = replyAgain(state, command.requestId(), command.replyTo());
        if (duplicate.isPresent()) {
            return duplicate.get();
        }
        if (title == null) {
            log(command.requestId(), "return", Status.NOT_FOUND);
            return Effect().reply(command.replyTo(), new Reply(Status.NOT_FOUND, "No book with ISBN " + isbn, null));
        }
        if (!state.borrowed()) {
            log(command.requestId(), "return", Status.NOT_BORROWED);
            return Effect().reply(command.replyTo(),
                    new Reply(Status.NOT_BORROWED, "Book " + isbn + " (" + title + ") is not borrowed", title));
        }
        log(command.requestId(), "return", Status.RETURNED);
        return Effect()
                .persist(new BookReturned(isbn, command.requestId()))
                .thenReply(command.replyTo(), newState -> reply(Status.RETURNED));
    }

    /**
     * Exercise 02/ex2: the request already changed this book -> same answer again, NO new event.
     * (Requests that were rejected are not stored; asking again simply gives the same rejection,
     * unless the book has changed in the meantime.)
     */
    private Optional<Effect<Event, State>> replyAgain(State state, String requestId, ActorRef<Reply> replyTo) {
        return state.find(requestId).map(handled -> {
            context.getLog().info("BookActor {} on {}: request {} is a DUPLICATE -> {} again",
                    isbn, LibraryMain.NODE, requestId, handled.status());
            Effect<Event, State> effect = Effect().reply(replyTo, reply(handled.status()));
            return effect;
        });
    }

    private Reply reply(Status status) {
        return switch (status) {
            case BORROWED -> new Reply(Status.BORROWED, "Borrowed " + title, title);
            case RETURNED -> new Reply(Status.RETURNED, "Returned " + title, title);
            default -> new Reply(status, status.name(), title);
        };
    }

    @Override
    public EventHandler<State, Event> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(BookBorrowed.class, (state, event) -> state.with(true, event.requestId(), Status.BORROWED))
                .onEvent(BookReturned.class, (state, event) -> state.with(false, event.requestId(), Status.RETURNED))
                .build();
    }

    private void log(String requestId, String action, Status status) {
        context.getLog().info("BookActor {} on {}: {} request {} -> {}", isbn, LibraryMain.NODE, action, requestId, status);
    }
}
