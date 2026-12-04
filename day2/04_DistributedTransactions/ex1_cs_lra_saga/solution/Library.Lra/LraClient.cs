using System.Net;
using System.Text;

namespace Library.Lra;

/// <summary>
/// The LRA protocol over HTTP - what the Quarkus annotations (@LRA, @Compensate, @Complete, @AfterLRA) do for you
/// in Java. MicroProfile LRA is a REST protocol, so any language can take part; .NET simply has no annotations for it.
///
///   POST {coordinator}/start?ClientID=..&amp;TimeLimit=ms  -> 201, body = LRA id (a URL)       (orchestrator)
///   PUT  {lraId}   Link: &lt;..compensate&gt;; rel="compensate", &lt;..complete&gt;; rel="complete"   (participant joins)
///   PUT  {lraId}/close   -> the coordinator calls every participant's "complete" URL         (orchestrator)
///   PUT  {lraId}/cancel  -> the coordinator calls every participant's "compensate" URL       (orchestrator)
///
/// The coordinator calls the participants with PUT and the header "Long-Running-Action: {lraId}".
/// </summary>
public sealed class LraClient(HttpClient http)
{
    /// <summary>Header with the LRA id, on every call inside an LRA and on the callbacks (LRA_HTTP_CONTEXT_HEADER).</summary>
    public const string ContextHeader = "Long-Running-Action";

    /// <summary>Header with the id of the ENDED LRA on the "after" callback (LRA_HTTP_ENDED_CONTEXT_HEADER).</summary>
    public const string EndedContextHeader = "Long-Running-Action-Ended";

    /// <summary>Starts a new LRA. http.BaseAddress = coordinator URL, e.g. http://lra-coordinator:8080/lra-coordinator/</summary>
    /// <param name="timeLimit">null/zero = no limit; otherwise the coordinator CANCELS the LRA when it is not closed in time</param>
    public async Task<Uri> StartAsync(string clientId, TimeSpan? timeLimit = null, CancellationToken ct = default)
    {
        var ms = (long)(timeLimit?.TotalMilliseconds ?? 0);
        using var response = await http.PostAsync($"start?ClientID={Uri.EscapeDataString(clientId)}&TimeLimit={ms}", null, ct);
        response.EnsureSuccessStatusCode();
        var body = (await response.Content.ReadAsStringAsync(ct)).Trim().Trim('"');   // some versions quote the URL
        return new Uri(body);
    }

    /// <summary>
    /// Joins the LRA as a participant: the coordinator stores our callback URLs (and the opaque data, which it sends
    /// back with the callbacks). Returns false if the LRA is no longer active (closed, cancelled, timed out).
    /// </summary>
    public async Task<bool> JoinAsync(Uri lraId, Uri compensate, Uri complete, Uri? after = null, string? data = null,
        CancellationToken ct = default)
    {
        var links = new List<string> { Link(compensate, "compensate"), Link(complete, "complete") };
        if (after is not null)
        {
            links.Add(Link(after, "after"));
        }
        using var request = new HttpRequestMessage(HttpMethod.Put, lraId)
        {
            Content = new StringContent(data ?? "", Encoding.UTF8, "text/plain")
        };
        request.Headers.TryAddWithoutValidation("Link", string.Join(",", links));
        using var response = await http.SendAsync(request, ct);
        if (response.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.NotFound)
        {
            return false;                                   // 412: LRA not active any more, 404: unknown LRA
        }
        response.EnsureSuccessStatusCode();
        return true;
    }

    /// <summary>Success: the coordinator calls "complete" on every participant.</summary>
    public Task CloseAsync(Uri lraId, CancellationToken ct = default) => End(lraId, "close", ct);

    /// <summary>Failure: the coordinator calls "compensate" on every participant.</summary>
    public Task CancelAsync(Uri lraId, CancellationToken ct = default) => End(lraId, "cancel", ct);

    /// <summary>Status text: Active, Closing, Closed, Cancelling, Cancelled, FailedToClose, FailedToCancel.</summary>
    public async Task<string?> StatusAsync(Uri lraId, CancellationToken ct = default)
    {
        using var response = await http.GetAsync(new Uri(lraId + "/status"), ct);
        return response.IsSuccessStatusCode ? (await response.Content.ReadAsStringAsync(ct)).Trim('"') : null;
    }

    private async Task End(Uri lraId, string action, CancellationToken ct)
    {
        using var response = await http.PutAsync(new Uri(lraId + "/" + action), null, ct);
        response.EnsureSuccessStatusCode();
    }

    private static string Link(Uri uri, string rel) => $"<{uri}>; rel=\"{rel}\"; title=\"{rel} URI\"; type=\"text/plain\"";
}

/// <summary>Helpers for participants and orchestrators.</summary>
public static class Lra
{
    /// <summary>The LRA id of an incoming call or callback, or null.</summary>
    public static Uri? IdOf(HttpRequest request, string header = LraClient.ContextHeader) =>
        request.Headers.TryGetValue(header, out var value) && Uri.TryCreate(value.ToString(), UriKind.Absolute, out var id)
            ? id
            : null;

    /// <summary>Last part of the LRA id, for short log lines.</summary>
    public static string Short(Uri? lraId) => lraId is null ? "-" : lraId.Segments[^1][..Math.Min(8, lraId.Segments[^1].Length)];

    /// <summary>Participant answers to the coordinator (MicroProfile ParticipantStatus names).</summary>
    public const string Compensated = "Compensated";
    public const string Completed = "Completed";
}
