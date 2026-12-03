using System.Net;
using Library.Client;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

// Command line (exercise 03/ex3, C#):
//
//   dotnet Library.Client.dll [rounds] [isbn]
//
// 1. Reads the book list `rounds` times through the ETag cache and prints where each answer came from.
// 2. If an ISBN is given: borrows it (the list and its ETag change on the server),
//    then reads the list `rounds` times again.
//
// Exit code: 0 = OK, 1 = the borrow failed (404 / 409).
// Server URL: appsettings.json "Library:Url", or environment variable Library__Url.

// No args (they are ours, not configuration). ContentRoot = folder of the .dll, so appsettings.json is found
// also when the program is started from another working directory (as in Docker Compose).
var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    ContentRootPath = AppContext.BaseDirectory
});
var url = builder.Configuration["Library:Url"] ?? "http://localhost:8080";

builder.Services
    .AddHttpClient<LibraryApi>(client =>
    {
        client.BaseAddress = new Uri(url.TrimEnd('/') + "/");
        client.Timeout = TimeSpan.FromSeconds(5);                         // whole request (read timeout)
    })
    .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
    {
        ConnectTimeout = TimeSpan.FromSeconds(2)                          // do not wait forever for the server
    });
// Transient like the typed client; we resolve it ONCE below and keep that instance (and its cache) for the run.
builder.Services.AddTransient<CachingBookClient>();

using var host = builder.Build();
var books = host.Services.GetRequiredService<CachingBookClient>();
var api = host.Services.GetRequiredService<LibraryApi>();

var rounds = args.Length > 0 && !string.IsNullOrWhiteSpace(args[0]) ? int.Parse(args[0]) : 5;
var isbn = args.Length > 1 && !string.IsNullOrWhiteSpace(args[1]) ? args[1] : null;

await ReadList(rounds);

var exitCode = 0;
if (isbn is not null)
{
    Console.WriteLine();
    Console.WriteLine($"== PUT /books/{isbn}/borrow");
    using (var response = await api.BorrowAsync(isbn))
    {
        Console.WriteLine($"  HTTP {(int)response.StatusCode}  {await response.Content.ReadAsStringAsync()}");
        exitCode = response.StatusCode == HttpStatusCode.OK ? 0 : 1;
    }
    Console.WriteLine();
    await ReadList(rounds);
}
return exitCode;

async Task ReadList(int count)
{
    Console.WriteLine($"== GET /books_etag x {count}");
    for (var i = 1; i <= count; i++)
    {
        var r = await books.BooksAsync();
        var borrowed = r.Books.Count(b => b.Borrowed);
        Console.WriteLine($"  {i}. HTTP {r.HttpStatus}  {r.Source.ToString().ToUpperInvariant(),-6}  " +
                          $"ETag {r.Etag,-20}  {r.Books.Count} books, {borrowed} borrowed");
    }
}
