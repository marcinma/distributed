using System.ComponentModel.DataAnnotations;

namespace Library.Api;

/// <summary>
/// Request body of POST /books (exercise 03/ex2). The attributes are checked by AddValidation()
/// before the endpoint runs; a violation gives HTTP 400 with a list of the wrong fields.
/// Nullable properties: a missing field arrives as null and is reported by [Required], not by the JSON reader.
/// </summary>
public sealed record NewBook
{
    [Required(ErrorMessage = "isbn is required")]
    [RegularExpression(@"\d{3}-\d{10}", ErrorMessage = "isbn must look like 978-0135957059")]
    public string? Isbn { get; init; }

    [Required(ErrorMessage = "title is required")]
    [MaxLength(200, ErrorMessage = "title must have at most 200 characters")]
    public string? Title { get; init; }
}
