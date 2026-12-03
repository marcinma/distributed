using Akka.Actor;
using Akka.Cluster;
using Akka.Cluster.Sharding;
using Akka.Event;
using Akka.Persistence;

namespace Library.Api.Actors;

// ---- Protocol of the MemberActor (exercise 02/ex3) ----

/// <summary>A command for one member. MemberId = entity id.</summary>
public interface IMemberCommand
{
    string MemberId { get; }
}

/// <summary>Saga step 1: reserve a loan slot for this book.</summary>
public sealed record Reserve(string MemberId, string RequestId, string Isbn) : IMemberCommand;

/// <summary>Compensation of Reserve, and also used after a successful return: free the slot of this book.</summary>
public sealed record Release(string MemberId, string RequestId, string Isbn) : IMemberCommand;

/// <param name="Ok">Reserve: slot reserved (or already held). Release: always true.</param>
/// <param name="NewlyReserved">true only if THIS Reserve created the slot. Only then may the saga release it as
/// compensation - otherwise it would take away a loan the member really has.</param>
/// <param name="Loans">books the member has now</param>
public sealed record MemberReply(bool Ok, bool NewlyReserved, string Message, IReadOnlyList<string> Loans);

public sealed record LoanReserved(string Isbn, string RequestId);

public sealed record LoanReleased(string Isbn, string RequestId);

/// <summary>
/// One actor per library member (entity id = memberId), sharded and event sourced like BookActor (exercise 02/ex3).
/// Rule: a member may have at most <see cref="MaxLoans"/> books at the same time.
///
/// A borrow now touches TWO actors - possibly on two nodes. There is no transaction across actors; the
/// BorrowProcessor runs a small SAGA instead:
///   1. MemberActor.Reserve  (reserve a loan slot)  -- fails? -> answer LIMIT_REACHED, stop
///   2. BookActor.Borrow     (borrow the book)      -- fails? -> 3.
///   3. MemberActor.Release  (COMPENSATION: give the slot back)
/// Both commands are idempotent (keyed by ISBN), so the saga can be repeated after a crash.
/// </summary>
public sealed class MemberActor : ReceivePersistentActor
{
    public const string TypeName = "Member";
    public const int MaxLoans = 2;

    private readonly string _memberId;
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private List<string> _loans = [];

    public override string PersistenceId { get; }

    public MemberActor(string memberId)
    {
        _memberId = memberId;
        PersistenceId = $"{TypeName}|{memberId}";

        Recover<LoanReserved>(Apply);
        Recover<LoanReleased>(Apply);
        Command<Reserve>(OnReserve);
        Command<Release>(OnRelease);

        _log.Info("MemberActor {0} started on {1}", memberId, Cluster.Get(Context.System).SelfAddress);
    }

    private void OnReserve(Reserve command)
    {
        if (_loans.Contains(command.Isbn))
        {
            // Idempotent: the slot for this book is already held (repeated request, or the member has it)
            Reply("reserve", command.Isbn, command.RequestId, new MemberReply(true, false, "already reserved", _loans.ToList()));
            return;
        }
        if (_loans.Count >= MaxLoans)
        {
            Reply("reserve", command.Isbn, command.RequestId, new MemberReply(false, false,
                $"Member {_memberId} already has {MaxLoans} books [{string.Join(", ", _loans)}]", _loans.ToList()));
            return;
        }
        Persist(new LoanReserved(command.Isbn, command.RequestId), evt =>
        {
            Apply(evt);
            Reply("reserve", command.Isbn, command.RequestId, new MemberReply(true, true, "reserved", _loans.ToList()));
        });
    }

    private void OnRelease(Release command)
    {
        if (!_loans.Contains(command.Isbn))
        {
            // Idempotent: nothing to release (released before, or never reserved)
            Reply("release", command.Isbn, command.RequestId, new MemberReply(true, false, "not held", _loans.ToList()));
            return;
        }
        Persist(new LoanReleased(command.Isbn, command.RequestId), evt =>
        {
            Apply(evt);
            Reply("release", command.Isbn, command.RequestId, new MemberReply(true, false, "released", _loans.ToList()));
        });
    }

    private void Apply(LoanReserved evt) => _loans = [.. _loans, evt.Isbn];

    private void Apply(LoanReleased evt) => _loans = _loans.Where(isbn => isbn != evt.Isbn).ToList();

    private void Reply(string action, string isbn, string requestId, MemberReply reply)
    {
        _log.Info("MemberActor {0}: {1} {2} (request {3}) -> {4}", _memberId, action, isbn, requestId, reply.Message);
        Sender.Tell(reply);
    }
}

/// <summary>Sharding of MemberActor: entity = memberId, 30 shards.</summary>
public sealed class MemberMessageExtractor() : HashCodeMessageExtractor(30)
{
    public override string? EntityId(object message) => message switch
    {
        IMemberCommand command => command.MemberId,
        ShardRegion.StartEntity start => start.EntityId,
        _ => null
    };
}
