namespace Library.Api;

/// <summary>A book in the library (same fields as the gRPC message and the Java REST example).</summary>
public sealed record Book(string Isbn, string Title, bool Borrowed);

/// <summary>JSON error body, e.g. {"error":"No book with ISBN 123"}.</summary>
public sealed record ErrorMessage(string Error);
