package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.Database;
import java.sql.SQLException;

/**
 * Sizes of tables. On PostgreSQL they are read after {@code VACUUM (ANALYZE)}, so the dead tuples of a cleanup do not
 * count as growth. On MySQL a table is its primary key, so the index of the marks is zero and only the totals of the
 * two databases compare.
 */
final class Sizes {

    private Sizes() {
    }

    /**
     * Brings the statistics up to date, which on MySQL also hold the sizes.
     *
     * @param environment the environment
     * @param table       a table of the billing database
     * @throws SQLException when the statement fails
     */
    static void vacuum(BenchmarkEnvironment environment, String table) throws SQLException {
        environment.autocommit((mysql(environment) ? "ANALYZE TABLE " : "VACUUM (ANALYZE) ") + table);
    }

    /** @return the bytes of the table itself, without its secondary indexes */
    static long table(BenchmarkEnvironment environment, String table) throws SQLException {
        return environment.scalar(mysql(environment) ? inSchema("data_length", table)
                : "SELECT pg_relation_size('" + table + "')");
    }

    /** @return the bytes of the indexes of the table, on MySQL the secondary ones */
    static long indexes(BenchmarkEnvironment environment, String table) throws SQLException {
        return environment.scalar(mysql(environment) ? inSchema("index_length", table)
                : "SELECT pg_indexes_size('" + table + "')");
    }

    /** @return the bytes of the table and its indexes, on PostgreSQL also its TOAST */
    static long total(BenchmarkEnvironment environment, String table) throws SQLException {
        return mysql(environment) ? table(environment, table) + indexes(environment, table)
                : environment.scalar("SELECT pg_total_relation_size('" + table + "')");
    }

    static double mib(long bytes) {
        return bytes / 1024.0 / 1024.0;
    }

    /** The sizes MySQL keeps with the statistics, as {@link #vacuum} left them. */
    private static String inSchema(String column, String table) {
        return "SELECT " + column + " FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = '"
                + table + "'";
    }

    private static boolean mysql(BenchmarkEnvironment environment) {
        return environment.database() == Database.MYSQL;
    }
}
