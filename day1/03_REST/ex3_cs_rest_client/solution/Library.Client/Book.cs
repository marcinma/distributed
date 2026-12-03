namespace Library.Client;

/// <summary>Copy of the server's JSON format - no shared code with the server.</summary>
public sealed record Book(string Isbn, string Title, bool Borrowed);
