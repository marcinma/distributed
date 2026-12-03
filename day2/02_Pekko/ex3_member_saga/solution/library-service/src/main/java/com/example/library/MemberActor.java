package com.example.library;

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

/**
 * One actor per library member (entity id = memberId), sharded and event sourced like BookActor
 * (exercise 02/ex3).
 *
 * Rule: a member may have at most MAX_LOANS books at the same time.
 *
 * A borrow now touches TWO actors – the member and the book – possibly on two different nodes.
 * There is no transaction across two actors. BorrowStream runs a small SAGA instead:
 *
 *   1. MemberActor.Reserve   (reserve a loan slot)      -- fails? -> answer LIMIT_REACHED, stop
 *   2. BookActor.Borrow      (borrow the book)          -- fails? -> 3.
 *   3. MemberActor.Release   (COMPENSATION: give the slot back)
 *
 * Both commands are idempotent (keyed by ISBN), so the saga can be repeated after a crash.
 */
public class MemberActor extends EventSourcedBehavior<MemberActor.Command, MemberActor.Event, MemberActor.State> {

    public static final EntityTypeKey<Command> TYPE_KEY = EntityTypeKey.create(Command.class, "Member");

    /** Maximum number of borrowed books per member. */
    static final int MAX_LOANS = 2;

    // ---- Protocol -------------------------------------------------------------------------------------------

    public interface Command extends CborSerializable {
    }

    /** Saga step 1: reserve a loan slot for this book. */
    public record Reserve(String requestId, String isbn, ActorRef<Reply> replyTo) implements Command {
    }

    /** Compensation of Reserve, and also used after a successful return: free the slot of this book. */
    public record Release(String requestId, String isbn, ActorRef<Reply> replyTo) implements Command {
    }

    /**
     * @param ok            Reserve: slot reserved (or already held). Release: always true.
     * @param newlyReserved true only if THIS Reserve created the slot. Only then may the saga release it
     *                      as compensation – otherwise it would take away a loan the member really has.
     * @param message       text for the logs / the answer
     * @param loans         books the member has now
     */
    public record Reply(boolean ok, boolean newlyReserved, String message, List<String> loans)
            implements CborSerializable {
    }

    // ---- Events and state -----------------------------------------------------------------------------------

    public interface Event extends CborSerializable {
    }

    public record LoanReserved(String isbn, String requestId) implements Event {
    }

    public record LoanReleased(String isbn, String requestId) implements Event {
    }

    /** ISBNs the member has reserved or borrowed. */
    public record State(List<String> loans) implements CborSerializable {

        State plus(String isbn) {
            List<String> list = new ArrayList<>(loans);
            list.add(isbn);
            return new State(List.copyOf(list));
        }

        State minus(String isbn) {
            List<String> list = new ArrayList<>(loans);
            list.remove(isbn);
            return new State(List.copyOf(list));
        }
    }

    // ---- Behavior -------------------------------------------------------------------------------------------

    private final ActorContext<Command> context;
    private final String memberId;

    public static Behavior<Command> create(String memberId) {
        return Behaviors.setup(context -> new MemberActor(context, memberId));
    }

    private MemberActor(ActorContext<Command> context, String memberId) {
        super(PersistenceId.of(TYPE_KEY.name(), memberId));
        this.context = context;
        this.memberId = memberId;
        context.getLog().info("MemberActor {} started on {}", memberId, LibraryMain.NODE);
    }

    @Override
    public State emptyState() {
        return new State(List.of());
    }

    @Override
    public CommandHandler<Command, Event, State> commandHandler() {
        return newCommandHandlerBuilder()
                .forAnyState()
                .onCommand(Reserve.class, this::onReserve)
                .onCommand(Release.class, this::onRelease)
                .build();
    }

    private Effect<Event, State> onReserve(State state, Reserve command) {
        if (state.loans().contains(command.isbn())) {
            // Idempotent: the slot for this book is already held (repeated request, or the member has it)
            log("reserve", command, "already held");
            return Effect().reply(command.replyTo(), new Reply(true, false, "already reserved", state.loans()));
        }
        if (state.loans().size() >= MAX_LOANS) {
            log("reserve", command, "LIMIT_REACHED");
            return Effect().reply(command.replyTo(), new Reply(false, false,
                    "Member " + memberId + " already has " + MAX_LOANS + " books " + state.loans(), state.loans()));
        }
        log("reserve", command, "reserved");
        return Effect()
                .persist(new LoanReserved(command.isbn(), command.requestId()))
                .thenReply(command.replyTo(), newState -> new Reply(true, true, "reserved", newState.loans()));
    }

    private Effect<Event, State> onRelease(State state, Release command) {
        if (!state.loans().contains(command.isbn())) {
            // Idempotent: nothing to release (released before, or never reserved)
            log("release", command, "nothing to release");
            return Effect().reply(command.replyTo(), new Reply(true, false, "not held", state.loans()));
        }
        log("release", command, "released");
        return Effect()
                .persist(new LoanReleased(command.isbn(), command.requestId()))
                .thenReply(command.replyTo(), newState -> new Reply(true, false, "released", newState.loans()));
    }

    @Override
    public EventHandler<State, Event> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(LoanReserved.class, (state, event) -> state.plus(event.isbn()))
                .onEvent(LoanReleased.class, (state, event) -> state.minus(event.isbn()))
                .build();
    }

    private void log(String action, Command command, String outcome) {
        String isbn = command instanceof Reserve r ? r.isbn() : ((Release) command).isbn();
        String requestId = command instanceof Reserve r ? r.requestId() : ((Release) command).requestId();
        context.getLog().info("MemberActor {} on {}: {} {} (request {}) -> {}",
                memberId, LibraryMain.NODE, action, isbn, requestId, outcome);
    }
}
