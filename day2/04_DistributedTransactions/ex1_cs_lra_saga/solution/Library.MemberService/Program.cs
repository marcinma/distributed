using Library.Lra;

// Member service = LRA participant (exercise 04/ex1, C#). Rule: at most 2 books per member.
//
//   GET /members                         members and their loans
//   PUT /members/{id}/loans/{isbn}       joins the caller's LRA, adds the loan - or 409 LIMIT_REACHED
//   PUT /members/compensate              LRA cancelled -> remove the loan again
//   PUT /members/complete                LRA closed    -> the loan is final

const int maxLoans = 2;

var builder = WebApplication.CreateBuilder(args);
var coordinator = builder.Configuration["Lra:CoordinatorUrl"] ?? "http://localhost:50000/lra-coordinator";
var self = builder.Configuration["Lra:SelfUrl"] ?? "http://localhost:8082";
builder.Services.AddHttpClient<LraClient>(c => c.BaseAddress = new Uri(coordinator.TrimEnd('/') + "/"));

var app = builder.Build();
var log = app.Logger;

var loans = new SortedDictionary<string, List<string>>(StringComparer.Ordinal);   // memberId -> ISBNs (lock: loans)
var addedIn = new Dictionary<string, (string MemberId, string Isbn)>();            // LRA id -> loan   (lock: loans)

app.MapGet("/members", () =>
{
    lock (loans)
    {
        return loans.Select(e => new Member(e.Key, e.Value.ToList())).ToList();
    }
});

app.MapPut("/members/{memberId}/loans/{isbn}", async (string memberId, string isbn, HttpRequest request,
    LraClient lra, CancellationToken ct) =>
{
    if (Lra.IdOf(request) is not { } lraId)
    {
        return Results.Json(new ErrorMessage("No LRA (header Long-Running-Action missing)"), statusCode: 412);
    }
    if (!await lra.JoinAsync(lraId, new Uri($"{self}/members/compensate"), new Uri($"{self}/members/complete"),
            data: $"{memberId}/{isbn}", ct: ct))
    {
        return Results.Json(new ErrorMessage($"LRA {Lra.Short(lraId)} is not active any more"), statusCode: 412);
    }

    lock (loans)
    {
        if (!loans.TryGetValue(memberId, out var current))
        {
            loans[memberId] = current = [];
        }
        if (current.Count >= maxLoans)
        {
            log.LogInformation("LRA {Lra}: member {Member} has [{Loans}] -> LIMIT_REACHED", Lra.Short(lraId), memberId,
                string.Join(", ", current));
            return Results.Conflict(new ErrorMessage(
                $"LIMIT_REACHED: member {memberId} already has {maxLoans} books [{string.Join(", ", current)}]"));
        }
        current.Add(isbn);
        addedIn[lraId.ToString()] = (memberId, isbn);
        log.LogInformation("LRA {Lra}: member {Member} borrows {Isbn} -> [{Loans}]", Lra.Short(lraId), memberId, isbn,
            string.Join(", ", current));
        return Results.Ok(new Member(memberId, current.ToList()));
    }
});

app.MapPut("/members/compensate", (HttpRequest request) =>
{
    var lraId = Lra.IdOf(request);
    lock (loans)
    {
        if (lraId is not null && addedIn.Remove(lraId.ToString(), out var loan))
        {
            loans.GetValueOrDefault(loan.MemberId)?.Remove(loan.Isbn);
            log.LogInformation("LRA {Lra}: COMPENSATE -> loan {Isbn} of {Member} removed", Lra.Short(lraId), loan.Isbn, loan.MemberId);
        }
        else
        {
            log.LogInformation("LRA {Lra}: COMPENSATE -> nothing to undo", Lra.Short(lraId));
        }
    }
    return Results.Text(Lra.Compensated);
});

app.MapPut("/members/complete", (HttpRequest request) =>
{
    var lraId = Lra.IdOf(request);
    lock (loans)
    {
        addedIn.Remove(lraId?.ToString() ?? "");
    }
    log.LogInformation("LRA {Lra}: COMPLETE -> loan is final", Lra.Short(lraId));
    return Results.Text(Lra.Completed);
});

app.Run();

public sealed record Member(string MemberId, List<string> Loans);
public sealed record ErrorMessage(string Error);
