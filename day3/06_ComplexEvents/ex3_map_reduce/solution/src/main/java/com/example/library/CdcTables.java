package com.example.library;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.types.AtomicDataType;
import org.apache.flink.table.types.logical.BigIntType;

/**
 * PostgreSQL tables as Flink CDC tables (connector "postgres-cdc").
 * <p>
 * A CDC table is not a copy: Flink first reads all rows (snapshot), then every INSERT / UPDATE / DELETE
 * from the write-ahead log (WAL) through a replication slot. The table is a CHANGELOG:
 * +I insert, -U / +U old / new value of an update, -D delete.
 * <p>
 * Connection settings come from environment variables (Docker Compose sets them for the jobmanager,
 * where "flink run" builds the job). Workshop-only credentials.
 */
public final class CdcTables {

    static final String DB_HOST = env("DB_HOST", "localhost");
    static final String DB_PORT = env("DB_PORT", "5432");
    static final String DB_NAME = env("DB_NAME", "library");
    static final String DB_USER = env("DB_USER", "library");
    static final String DB_PASSWORD = env("DB_PASSWORD", "library");

    private CdcTables() {
    }

    /**
     * Table "borrowings". Every table needs its OWN replication slot (slotName).
     *
     * @param startupMode "initial" = snapshot + changes, "latest-offset" = only new changes,
     *                    "snapshot" = only the snapshot, then the source ends (bounded)
     */
    public static TableDescriptor borrowings(String slotName, String startupMode) {
        return postgresCdc("borrowings", slotName, startupMode, Schema.newBuilder()
                // Same style as the workshop snippet: logical type BIGINT NOT NULL ...
                .column("id", new AtomicDataType(new BigIntType(false)))
                // ... or the short form with DataTypes
                .column("isbn", DataTypes.STRING())
                .column("borrower", DataTypes.STRING())
                .column("borrowed_at", DataTypes.TIMESTAMP(3))
                .column("returned_at", DataTypes.TIMESTAMP(3))
                // Primary key: needed for the incremental snapshot (chunks by key) and for upserts
                .primaryKey("id")
                .build());
    }

    /** Table "books". */
    public static TableDescriptor books(String slotName, String startupMode) {
        return postgresCdc("books", slotName, startupMode, Schema.newBuilder()
                .column("isbn", DataTypes.STRING().notNull())
                .column("title", DataTypes.STRING())
                .column("borrowed", DataTypes.BOOLEAN())
                .primaryKey("isbn")
                .build());
    }

    /** Table "members" (exercise 04/ex2). */
    public static TableDescriptor members(String slotName, String startupMode) {
        return postgresCdc("members", slotName, startupMode, Schema.newBuilder()
                .column("member_id", DataTypes.STRING().notNull())
                .column("name", DataTypes.STRING())
                .column("max_loans", DataTypes.INT())
                .primaryKey("member_id")
                .build());
    }

    private static TableDescriptor postgresCdc(String table, String slotName, String startupMode, Schema schema) {
        return TableDescriptor.forConnector("postgres-cdc")
                .schema(schema)
                .option("hostname", DB_HOST)
                .option("port", DB_PORT)
                .option("username", DB_USER)
                .option("password", DB_PASSWORD)
                .option("database-name", DB_NAME)
                .option("schema-name", "public")
                .option("table-name", table)
                // One slot per table: PostgreSQL keeps the WAL for the slot until Flink confirms it
                .option("slot.name", slotName)
                // Logical decoding plugin built into PostgreSQL 10+ (nothing to install)
                .option("decoding.plugin.name", "pgoutput")
                .option("scan.startup.mode", startupMode)
                // Snapshot in chunks, in parallel, with checkpoints during the snapshot
                .option("scan.incremental.snapshot.enabled", "true")
                .build();
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
