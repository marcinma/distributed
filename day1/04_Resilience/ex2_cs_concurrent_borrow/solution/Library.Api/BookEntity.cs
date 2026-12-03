using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;

namespace Library.Api;

/// <summary>
/// Row of table "books" (exercise 04/ex1). The API keeps returning the record <see cref="Book"/>,
/// so the JSON does not change.
/// </summary>
[Table("books")]
public sealed class BookEntity
{
    [Key]
    [Column("isbn")]
    [MaxLength(20)]
    public required string Isbn { get; set; }

    [Column("title")]
    [MaxLength(200)]
    public required string Title { get; set; }

    [Column("borrowed")]
    public bool Borrowed { get; set; }

    public Book ToBook() => new(Isbn, Title, Borrowed);
}
