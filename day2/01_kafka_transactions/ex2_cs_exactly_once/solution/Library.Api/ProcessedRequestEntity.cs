using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;

namespace Library.Api;

/// <summary>
/// Row of table "processed_requests" (day 2 / 01 ex1): the answer we already gave for a request id.
/// Written in the SAME database transaction as the change of the book, so "book changed" and
/// "request remembered" can never be out of step - also not after a crash or a restart.
/// </summary>
[Table("processed_requests")]
public sealed class ProcessedRequestEntity
{
    [Key]
    [Column("request_id")]
    [MaxLength(100)]
    public required string RequestId { get; set; }

    /// <summary>borrow, return, ...</summary>
    [Column("operation")]
    [MaxLength(20)]
    public required string Operation { get; set; }

    /// <summary>The answer as JSON, sent again for a duplicate.</summary>
    [Column("result_json")]
    public required string ResultJson { get; set; }

    [Column("processed_at")]
    public DateTimeOffset ProcessedAt { get; set; }
}
