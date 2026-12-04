using System.Text.Json;

namespace Library.Cdc;

/// <summary>
/// The C# versions of the Spark examples of the Debezium base project:
///   change-log    - every row change, as Debezium sends it                         (ChangeLogMain)
///   borrow-stats  - live borrow / return counts per book and per borrower          (BorrowStatsMain)
///   books-mirror  - a copy of table books in memory                                (BooksMirrorMain)
/// </summary>
public static class Examples
{
    public const string BooksTopic = "library.public.books";
    public const string BorrowingsTopic = "library.public.borrowings";

    /// <summary>Example 1: one line per change event.</summary>
    public static void ChangeLog(string bootstrap, CancellationToken ct) =>
        CdcConsumer.Run(bootstrap, "change-log", [BooksTopic, BorrowingsTopic], change =>
            Console.WriteLine($"{change.Table,-11} op={change.Op} key={change.Key} txId={change.TxId} lsn={change.Lsn}" +
                              $" p{change.Partition}@{change.Offset}\n" +
                              $"    before={Compact(change.Before)}\n    after ={Compact(change.After)}"), ct);

    /// <summary>
    /// Example 2: counts derived from table borrowings (every EVENT is counted - see 05/ex3 for duplicates):
    ///   BORROWED  = a new row (op c, or op r in the snapshot)
    ///   RETURNED  = returned_at becomes not null (op u with before.returned_at null, or a snapshot / new row with it set)
    /// </summary>
    public static void BorrowStats(string bootstrap, CancellationToken ct)
    {
        var perBook = new SortedDictionary<string, long[]>(StringComparer.Ordinal);      // isbn -> [borrowed, returned]
        var perBorrower = new SortedDictionary<string, long[]>(StringComparer.Ordinal);  // borrower -> [total, notReturned]

        CdcConsumer.Run(bootstrap, "borrow-stats", [BorrowingsTopic], change =>
        {
            if (change.After is not { } after)
            {
                return;                                     // delete of a borrowing: not a borrow or a return
            }
            var isbn = after.Text("isbn") ?? "?";
            var borrower = after.Text("borrower") ?? "?";
            var createdOrRead = change.Op is "c" or "r";

            if (createdOrRead)
            {
                Count(perBook, isbn)[0]++;
                Count(perBorrower, borrower)[0]++;
                Count(perBorrower, borrower)[1]++;
            }
            var returnedNow = !after.IsNull("returned_at")
                              && (createdOrRead || (change.Op == "u" && change.Before is { } b && b.IsNull("returned_at")));
            if (returnedNow)
            {
                Count(perBook, isbn)[1]++;
                Count(perBorrower, borrower)[1]--;
            }
            PrintStats($"event {change.Op} borrowing {after.Text("id")}", perBook, perBorrower);
        }, ct);
    }

    /// <summary>Example 3: copy of table books - r/c/u: put "after", d: remove "before".</summary>
    public static void BooksMirror(string bootstrap, CancellationToken ct) =>
        Mirror(bootstrap, "books-mirror", BooksTopic, "isbn",
            row => $"{row.Text("isbn"),-15} {row.Text("title"),-28} borrowed={row.Text("borrowed")}", ct);

    /// <summary>A mirror of one table, keyed by one column. Prints the whole copy after every change.</summary>
    public static void Mirror(string bootstrap, string name, string topic, string keyColumn,
        Func<JsonElement, string> format, CancellationToken ct, bool printOldRow = false)
    {
        var copy = new SortedDictionary<string, JsonElement>(StringComparer.Ordinal);
        CdcConsumer.Run(bootstrap, name, [topic], change =>
        {
            var row = change.Row!.Value;
            var key = row.Text(keyColumn) ?? change.Key;
            if (change.Op == "d")
            {
                copy.Remove(key);
            }
            else
            {
                copy[key] = change.After!.Value;
            }
            Console.WriteLine($"-- op={change.Op} {key}");
            if (printOldRow && change.Op == "u" && change.Before is { } before)
            {
                Console.WriteLine($"   old: {format(before)}");
            }
            foreach (var entry in copy.Values)
            {
                Console.WriteLine($"   {format(entry)}");
            }
        }, ct);
    }

    private static long[] Count(SortedDictionary<string, long[]> map, string key) =>
        map.TryGetValue(key, out var c) ? c : map[key] = new long[2];

    private static void PrintStats(string title, SortedDictionary<string, long[]> perBook,
        SortedDictionary<string, long[]> perBorrower)
    {
        Console.WriteLine($"== {title}");
        Console.WriteLine($"  {"isbn",-15} {"borrowed",8} {"returned",8} {"out_now",7}");
        foreach (var (isbn, c) in perBook)
        {
            Console.WriteLine($"  {isbn,-15} {c[0],8} {c[1],8} {c[0] - c[1],7}");
        }
        Console.WriteLine($"  {"borrower",-10} {"total",5} {"not_returned",12}");
        foreach (var (borrower, c) in perBorrower)
        {
            Console.WriteLine($"  {borrower,-10} {c[0],5} {c[1],12}");
        }
    }

    private static string Compact(JsonElement? row) => row?.GetRawText() ?? "null";
}
