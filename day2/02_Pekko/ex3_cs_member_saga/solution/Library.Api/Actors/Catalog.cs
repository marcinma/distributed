namespace Library.Api.Actors;

/// <summary>The books the library owns (the same 5 books everywhere). The BookActor takes its title from here.</summary>
public static class Catalog
{
    private static readonly Dictionary<string, string> Titles = new()
    {
        ["978-0132350884"] = "Clean Code",
        ["978-0201633610"] = "Design Patterns",
        ["978-0134685991"] = "Effective Java",
        ["978-1617294945"] = "Spring in Action",
        ["978-0596007126"] = "Head First Design Patterns"
    };

    /// <summary>Title, or null for an unknown ISBN.</summary>
    public static string? Title(string isbn) => Titles.GetValueOrDefault(isbn);
}
