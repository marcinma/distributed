using System.Text.Json;

namespace Library.Cdc;

/// <summary>
/// One Debezium change event (JSON without schema, as configured in connector/library-postgres.json):
///
///   key   {"isbn":"978-..."}                                         - the primary key of the row
///   value {"before":{...}|null, "after":{...}|null,
///          "source":{"table":"books","lsn":...,"txId":...,...}, "op":"c|u|d|r", "ts_ms":...}
///
///   op: r = read (snapshot), c = create (INSERT), u = update, d = delete
/// </summary>
public sealed record ChangeEvent(
    string Op,
    JsonElement? Before,
    JsonElement? After,
    string Table,
    long? Lsn,
    long? TxId,
    string Key,
    int Partition,
    long Offset)
{
    public static ChangeEvent? Parse(string? key, string? value, int partition, long offset)
    {
        if (value is null)
        {
            return null;                                     // tombstone (switched off in the connector)
        }
        using var doc = JsonDocument.Parse(value);
        var root = doc.RootElement;
        var source = root.GetProperty("source");
        return new ChangeEvent(
            Op: root.GetProperty("op").GetString() ?? "?",
            Before: ReadRow(root, "before"),
            After: ReadRow(root, "after"),
            Table: source.TryGetProperty("table", out var t) ? t.GetString() ?? "?" : "?",
            Lsn: Number(source, "lsn"),
            TxId: Number(source, "txId"),
            Key: key ?? "",
            Partition: partition,
            Offset: offset);
    }

    /// <summary>The row of the event: "after" for r/c/u, "before" for d.</summary>
    public JsonElement? Row => After ?? Before;

    private static JsonElement? ReadRow(JsonElement root, string name) =>
        root.TryGetProperty(name, out var row) && row.ValueKind == JsonValueKind.Object ? row.Clone() : null;

    private static long? Number(JsonElement source, string name) =>
        source.TryGetProperty(name, out var n) && n.ValueKind == JsonValueKind.Number ? n.GetInt64() : null;
}

/// <summary>Small helpers to read columns of a row.</summary>
public static class RowExtensions
{
    public static string? Text(this JsonElement row, string column) =>
        !row.TryGetProperty(column, out var v) || v.ValueKind == JsonValueKind.Null ? null
        : v.ValueKind == JsonValueKind.String ? v.GetString() : v.GetRawText();      // numbers, true / false as in JSON

    public static bool IsNull(this JsonElement row, string column) =>
        !row.TryGetProperty(column, out var v) || v.ValueKind == JsonValueKind.Null;

    /// <summary>time.precision.mode=connect: TIMESTAMP columns arrive as milliseconds since 1970.</summary>
    public static string Time(this JsonElement row, string column) =>
        row.TryGetProperty(column, out var v) && v.ValueKind == JsonValueKind.Number
            ? DateTimeOffset.FromUnixTimeMilliseconds(v.GetInt64()).ToString("yyyy-MM-dd HH:mm")
            : "-";
}
