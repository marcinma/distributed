using Library.Cdc;

// C# consumers of the Debezium topics (day 2 / 05, C#). One program, one command per example:
//
//   dotnet Library.Cdc.dll change-log | borrow-stats | books-mirror | members-mirror
//
// Kafka: environment variable KAFKA_BOOTSTRAP_SERVERS (default localhost:9094 - the host listener). Ctrl+C stops.

var bootstrap = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9094";
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var command = args.Length > 0 ? args[0] : "change-log";
switch (command)
{
    case "change-log": Examples.ChangeLog(bootstrap, cts.Token); break;
    case "borrow-stats": Examples.BorrowStats(bootstrap, cts.Token); break;
    case "books-mirror": Examples.BooksMirror(bootstrap, cts.Token); break;
    case "members-mirror": Members.MembersMirror(bootstrap, cts.Token); break;      // exercise 05/ex1
    default:
        Console.Error.WriteLine($"Unknown command '{command}'. Use change-log, borrow-stats, books-mirror or members-mirror.");
        return 1;
}
return 0;
