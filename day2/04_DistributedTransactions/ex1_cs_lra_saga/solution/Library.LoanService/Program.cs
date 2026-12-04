using System.Net;
using Library.Lra;

// Loan service = the ORCHESTRATOR of the saga (exercise 04/ex1, C#). C# version of @LRA(REQUIRES_NEW) on POST /loans:
//
//   POST /loans {"memberId":"anna","isbn":"978-..."}
//     1. coordinator: start LRA                       -> LRA id (URL)
//     2. PUT book-service/books/{isbn}/borrow          with header Long-Running-Action -> the service joins the LRA
//     3. PUT member-service/members/{id}/loans/{isbn}  with the same header            -> joins too
//     4. all ok  -> close the LRA  -> coordinator calls ".../complete" on both  -> 201
//        a step failed -> cancel   -> coordinator calls ".../compensate" on both -> the step's status code
//
// Config: Lra:CoordinatorUrl, Services:Books, Services:Members (env Lra__CoordinatorUrl, Services__Books, ...).

var builder = WebApplication.CreateBuilder(args);
var config = builder.Configuration;
var coordinator = config["Lra:CoordinatorUrl"] ?? "http://localhost:50000/lra-coordinator";
builder.Services.AddHttpClient<LraClient>(c => c.BaseAddress = new Uri(coordinator.TrimEnd('/') + "/"));
builder.Services.AddHttpClient("books", c => c.BaseAddress = new Uri(config["Services:Books"] ?? "http://localhost:8081"));
builder.Services.AddHttpClient("members", c => c.BaseAddress = new Uri(config["Services:Members"] ?? "http://localhost:8082"));

var app = builder.Build();
var log = app.Logger;

app.MapPost("/loans", async (NewLoan loan, LraClient lra, IHttpClientFactory clients, CancellationToken ct) =>
{
    var lraId = await lra.StartAsync("loan-service", ct: ct);
    log.LogInformation("LRA {Lra}: start - member {Member}, book {Isbn}", Lra.Short(lraId), loan.MemberId, loan.Isbn);

    // Step 1: the book (library first - see the README question about the order)
    var step1 = await CallInLra(clients.CreateClient("books"), $"books/{loan.Isbn}/borrow", lraId, ct);
    if (!step1.IsSuccessStatusCode)
    {
        return await Cancel(lra, lraId, "step 1 (book)", step1, ct);
    }

    // Step 2: the member's limit
    var step2 = await CallInLra(clients.CreateClient("members"), $"members/{loan.MemberId}/loans/{loan.Isbn}", lraId, ct);
    if (!step2.IsSuccessStatusCode)
    {
        return await Cancel(lra, lraId, "step 2 (member)", step2, ct);
    }

    await lra.CloseAsync(lraId, ct);
    log.LogInformation("LRA {Lra}: both steps ok -> CLOSE", Lra.Short(lraId));
    return Results.Json(new LoanResult("BORROWED", $"{loan.Isbn} borrowed by {loan.MemberId}", lraId.ToString()),
        statusCode: StatusCodes.Status201Created);
});

app.Run();

// A participant call inside the LRA: the LRA id travels in the header Long-Running-Action.
static async Task<StepResult> CallInLra(HttpClient client, string path, Uri lraId, CancellationToken ct)
{
    using var request = new HttpRequestMessage(HttpMethod.Put, path);
    request.Headers.Add(LraClient.ContextHeader, lraId.ToString());
    using var response = await client.SendAsync(request, ct);
    return new StepResult(response.StatusCode, await response.Content.ReadAsStringAsync(ct));
}

// A step failed: cancel the LRA (the coordinator compensates the steps that joined) and answer with the step's status.
async Task<IResult> Cancel(LraClient lra, Uri lraId, string step, StepResult failed, CancellationToken ct)
{
    log.LogInformation("LRA {Lra}: {Step} failed ({Status}) -> CANCEL", Lra.Short(lraId), step, (int)failed.Status);
    await lra.CancelAsync(lraId, ct);
    return Results.Content(failed.Body, "application/json", statusCode: (int)failed.Status);
}

public sealed record NewLoan(string MemberId, string Isbn);
public sealed record LoanResult(string Status, string Message, string Lra);
public sealed record StepResult(HttpStatusCode Status, string Body)
{
    public bool IsSuccessStatusCode => (int)Status is >= 200 and < 300;
}
