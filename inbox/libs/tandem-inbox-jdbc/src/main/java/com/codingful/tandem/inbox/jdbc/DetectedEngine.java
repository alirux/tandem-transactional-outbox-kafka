package com.codingful.tandem.inbox.jdbc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

/**
 * The engine of one store: recognised from the database at the first use, with the schema check that follows it, each
 * done once (LLD-mysql §2). A refusal is not kept, so the next use looks again.
 */
final class DetectedEngine {

    private static final System.Logger LOG = System.getLogger("com.codingful.tandem.inbox.jdbc");

    /** The LTS lines, each one run by CI (LLD-release §4). */
    private static final List<String> MYSQL_SUPPORTED = List.of("8.4", "9.7");

    private volatile MarkEngine engine;
    private volatile boolean schemaChecked;

    /** Recognises the engine from the first connection. */
    DetectedEngine() {
    }

    /** Always {@code engine}. */
    DetectedEngine(MarkEngine engine) {
        this.engine = engine;
    }

    /**
     * The engine for the database of {@code connection}. Both drivers answer from what the server told them when the
     * connection was opened: no statement runs, so the snapshot of the caller's transaction is not taken here.
     *
     * @throws IllegalStateException when the database is one the stores do not run on
     */
    MarkEngine on(Connection connection) throws SQLException {
        MarkEngine known = engine;
        if (known == null) {
            synchronized (this) {
                known = engine;
                if (known == null) {
                    DatabaseMetaData database = connection.getMetaData();
                    known = of(database.getDatabaseProductName(), database.getDatabaseProductVersion(),
                            database.getDatabaseMajorVersion(), database.getDatabaseMinorVersion());
                    engine = known;
                }
            }
        }
        return known;
    }

    /** Fails fast on a schema this release cannot use (HLD-data-model §4), once per store. */
    void checkSchema(Connection connection) throws SQLException {
        if (!schemaChecked) {
            on(connection).checkSchema(connection);
            schemaChecked = true;
        }
    }

    /** The table of LLD-mysql §2. */
    static MarkEngine of(String product, String version, int major, int minor) {
        // MySQL's driver calls a MariaDB server MySQL too: only the version tells it.
        if (names(product, "mariadb") || names(product, "mysql") && names(version, "mariadb")) {
            throw refused("MariaDB", version);
        }
        if (!names(product, "mysql")) {
            return new PostgresEngine(JdbcMarkStore.Form.PLAIN);
        }
        if (major < 8 || major == 8 && minor < 4) {
            throw refused("MySQL", version);
        }
        if (!MYSQL_SUPPORTED.contains(major + "." + minor)) {
            LOG.log(System.Logger.Level.WARNING, () -> "MySQL version not verified, the supported ones are "
                    + String.join(" and ", MYSQL_SUPPORTED) + " version:" + version);
        }
        return new MySqlEngine();
    }

    private static boolean names(String text, String product) {
        return text != null && text.toLowerCase(Locale.ROOT).contains(product);
    }

    private static IllegalStateException refused(String product, String version) {
        return new IllegalStateException("Tandem Inbox does not run on " + product + " " + version
                + ": it needs PostgreSQL, or MySQL " + String.join(" or ", MYSQL_SUPPORTED));
    }
}
