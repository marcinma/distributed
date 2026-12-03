using Library.BorrowClient;

// Command line: borrow one book over Kafka, print the result, exit (exercise 05/ex1, C#).
//
//   dotnet Library.BorrowClient.dll [isbn] [memberId]          (memberId: day 2 / 02 ex3 - borrow saga with a limit)
//
// Exit code: 0 = BORROWED, 1 = NOT_FOUND, ALREADY_BORROWED or LIMIT_REACHED, 2 = no answer (timeout).
// Kafka: environment variable KAFKA_BOOTSTRAP_SERVERS (default localhost:9094, the host listener).

const string defaultIsbn = "978-0134685991";
var isbn = args.Length > 0 && !string.IsNullOrWhiteSpace(args[0]) ? args[0] : defaultIsbn;
var memberId = args.Length > 1 && !string.IsNullOrWhiteSpace(args[1]) ? args[1] : null;
var bootstrap = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9094";
var timeout = TimeSpan.FromSeconds(15);

Console.WriteLine(memberId is null ? $"== borrow {isbn}" : $"== borrow {isbn} for member {memberId}");
using var client = new BorrowClient(bootstrap);
try
{
    var result = await client.BorrowAsync(isbn, timeout, memberId);
    Console.WriteLine($"{result.Status}: {result.Message}");
    if (result.Book is not null)
    {
        Console.WriteLine(result.Book);
    }
    return result.Status == "BORROWED" ? 0 : 1;
}
catch (TimeoutException)
{
    Console.WriteLine($"TIMEOUT: no answer within {timeout.TotalSeconds} s. Is library-server running?");
    return 2;
}
