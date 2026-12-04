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

/**
 * One actor per book (entity id = ISBN).
 *
 * - Cluster Sharding: there is exactly one BookActor per ISBN in the whole cluster.
 *   Messages for that ISBN are routed to the node where it lives.
 * - One message at a time: two borrows of the same book can never run in parallel, so no locks are needed.
 * - Event sourcing: a successful borrow stores the event BookBorrowed in PostgreSQL. When the actor starts
 *   again (restart, or moved to another node) Pekko replays its events and the book is still borrowed.
 */
public class BookActor extends EventSourcedBehavior<BookActor.Command, BookActor.Event, BookActor.State> {

    /** Name of this entity type in the cluster; also the prefix of the persistence id ("Book|978-..."). */
    public static final EntityTypeKey<Command> TYPE_KEY = EntityTypeKey.create(Command.class, "Book");

    // ---- Protocol -------------------------------------------------------------------------------------------

    /** Messages the actor accepts. */
    public interface Command extends CborSerializable {
    }

    /** Borrow this book. The answer goes to replyTo. */
    public record Borrow(String requestId, ActorRef<Reply> replyTo) implements Command {
    }

    /** Return this book (exercise 02/ex1). The answer goes to replyTo. */
    public record Return(String requestId, ActorRef<Reply> replyTo) implements Command {
    }

    /** Answer to Borrow and Return. */
    public record Reply(Status status, String message, String title) implements CborSerializable {
    }

    // ---- Events and state -----------------------------------------------------------------------------------

    /** Stored events (journal table event_journal). */
    public interface Event extends CborSerializable {
    }

    public record BookBorrowed(String isbn) implements Event {
    }

    /** Exercise 02/ex1. A NEW event type: old journals simply do not contain it. */
    public record BookReturned(String isbn) implements Event {
    }

    /** State in memory, rebuilt from the events. */
    public record State(boolean borrowed) implements CborSerializable {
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
        return new State(false);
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
        if (title == null) {
            log(command, Status.NOT_FOUND);
            return Effect().reply(command.replyTo(),
                    new Reply(Status.NOT_FOUND, "No book with ISBN " + isbn, null));
        }
        if (state.borrowed()) {
            log(command, Status.ALREADY_BORROWED);
            return Effect().reply(command.replyTo(),
                    new Reply(Status.ALREADY_BORROWED, "Book " + isbn + " (" + title + ") is already borrowed", title));
        }
        // Store the event first; reply only after it is saved in PostgreSQL.
        log(command, Status.BORROWED);
        return Effect()
                .persist(new BookBorrowed(isbn))
                .thenReply(command.replyTo(), newState -> new Reply(Status.BORROWED, "Borrowed " + title, title));
    }

    /** Exercise 02/ex1: same pattern as onBorrow – check the state, persist the event, then reply. */
    private Effect<Event, State> onReturn(State state, Return command) {
        if (title == null) {
            log(command.requestId(), "return", Status.NOT_FOUND);
            return Effect().reply(command.replyTo(),
                    new Reply(Status.NOT_FOUND, "No book with ISBN " + isbn, null));
        }
        if (!state.borrowed()) {
            log(command.requestId(), "return", Status.NOT_BORROWED);
            return Effect().reply(command.replyTo(),
                    new Reply(Status.NOT_BORROWED, "Book " + isbn + " (" + title + ") is not borrowed", title));
        }
        log(command.requestId(), "return", Status.RETURNED);
        return Effect()
                .persist(new BookReturned(isbn))
                .thenReply(command.replyTo(), newState -> new Reply(Status.RETURNED, "Returned " + title, title));
    }

    @Override
    public EventHandler<State, Event> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(BookBorrowed.class, (state, event) -> new State(true))
                .onEvent(BookReturned.class, (state, event) -> new State(false))
                .build();
    }

    private void log(Borrow command, Status status) {
        log(command.requestId(), "borrow", status);
    }

    private void log(String requestId, String action, Status status) {
        context.getLog().info("BookActor {} on {}: {} request {} -> {}", isbn, LibraryMain.NODE, action, requestId, status);
    }
}
