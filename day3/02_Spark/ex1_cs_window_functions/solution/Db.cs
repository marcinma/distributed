using System.Data.Common;
using System.Globalization;
using System.Text;
using DuckDB.NET.Data;

namespace Library;

/// <summary>
/// Shared code of all examples: an in-process DuckDB database that reads the PostgreSQL tables.
///
/// DuckDB is the analytics engine (like a local Spark): it runs the SQL, joins, aggregations and window functions
/// in this process, on all CPU cores. The PostgreSQL tables are "attached" with DuckDB's postgres extension:
/// DuckDB reads them with the COPY protocol when a query needs them, and sends simple filters to PostgreSQL.
///
/// Settings come from environment variables. The defaults match the local workshop container in
/// docker-compose.yml (user/password "library" is not a real secret).
/// </summary>
public static class Db
{
    /// <summary>libpq connection string of the library database.</summary>
    public static readonly string PostgresConnection =
        Env("PG_CONNECTION", "host=localhost port=5432 dbname=library user=library password=library");

    /// <summary>
    /// Opens an in-memory DuckDB database, attaches PostgreSQL as catalog "pg" and creates the views
    /// books and borrowings. Dispose the connection at the end (using).
    /// </summary>
    public static DuckDBConnection Open(bool readOnly = true)
    {
        var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        // The postgres extension is downloaded once per container (internet access needed)
        Execute(connection, "INSTALL postgres");
        Execute(connection, "LOAD postgres");
        Execute(connection, $"ATTACH '{PostgresConnection}' AS pg (TYPE postgres{(readOnly ? ", READ_ONLY" : "")})");
        // Views: nothing is read from PostgreSQL until a query uses them
        Execute(connection, "CREATE VIEW books AS SELECT * FROM pg.public.books");
        Execute(connection, "CREATE VIEW borrowings AS SELECT * FROM pg.public.borrowings");
        return connection;
    }

    public static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    /// <summary>Runs a query and maps every row with <paramref name="map"/>.</summary>
    public static List<T> Query<T>(DuckDBConnection connection, string sql, Func<DbDataReader, T> map)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var rows = new List<T>();
        while (reader.Read())
        {
            rows.Add(map(reader));
        }
        return rows;
    }

    public static T Scalar<T>(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return (T)Convert.ChangeType(command.ExecuteScalar()!, typeof(T), CultureInfo.InvariantCulture);
    }

    /// <summary>Runs a query and prints the result as a table (like a SQL client).</summary>
    public static void Show(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var headers = Enumerable.Range(0, reader.FieldCount).Select(reader.GetName).ToArray();
        var rows = new List<object?[]>();
        while (reader.Read())
        {
            rows.Add(Enumerable.Range(0, reader.FieldCount)
                .Select(i => reader.IsDBNull(i) ? null : reader.GetValue(i)).ToArray());
        }
        PrintTable(headers, rows);
    }

    /// <summary>The physical plan DuckDB would run for <paramref name="sql"/> (EXPLAIN).</summary>
    public static void Explain(DuckDBConnection connection, string sql)
    {
        foreach (var line in Query(connection, "EXPLAIN " + sql, r => r.GetString(1)))
        {
            Console.WriteLine(line);
        }
    }

    public static void PrintTable(string[] headers, IReadOnlyList<object?[]> rows)
    {
        var cells = rows.Select(r => r.Select(Format).ToArray()).ToList();
        var widths = headers.Select((h, i) => Math.Max(h.Length, cells.Count == 0 ? 0 : cells.Max(r => r[i].Length)))
            .ToArray();
        var line = "+" + string.Join("+", widths.Select(w => new string('-', w + 2))) + "+";

        var sb = new StringBuilder();
        sb.AppendLine(line);
        sb.AppendLine("| " + string.Join(" | ", headers.Select((h, i) => h.PadRight(widths[i]))) + " |");
        sb.AppendLine(line);
        foreach (var row in cells)
        {
            sb.AppendLine("| " + string.Join(" | ", row.Select((c, i) => c.PadRight(widths[i]))) + " |");
        }
        sb.AppendLine(line);
        sb.AppendLine($"({cells.Count} rows)");
        Console.WriteLine(sb.ToString());
    }

    private static string Format(object? value) => value switch
    {
        null => "NULL",
        DateTime t => t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
        DateOnly d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "",
    };

    public static string Env(string name, string defaultValue)
    {
        var value = Environment.GetEnvironmentVariable(name);
        return string.IsNullOrWhiteSpace(value) ? defaultValue : value;
    }
}
