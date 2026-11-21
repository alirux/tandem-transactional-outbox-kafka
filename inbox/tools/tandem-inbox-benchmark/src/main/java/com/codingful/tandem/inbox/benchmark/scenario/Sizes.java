package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import java.sql.SQLException;

/** Sizes of tables, read after {@code VACUUM (ANALYZE)} so the dead tuples of a cleanup do not count as growth. */
final class Sizes {

    private Sizes() {
    }

    /**
     * @param environment the environment
     * @param table       a table of the billing database
     * @throws SQLException when the vacuum fails
     */
    static void vacuum(BenchmarkEnvironment environment, String table) throws SQLException {
        environment.autocommit("VACUUM (ANALYZE) " + table);
    }

    /** @return the bytes of the table itself, without its indexes */
    static long table(BenchmarkEnvironment environment, String table) throws SQLException {
        return environment.scalar("SELECT pg_relation_size('" + table + "')");
    }

    /** @return the bytes of the indexes of the table */
    static long indexes(BenchmarkEnvironment environment, String table) throws SQLException {
        return environment.scalar("SELECT pg_indexes_size('" + table + "')");
    }

    /** @return the bytes of the table, its indexes and its TOAST */
    static long total(BenchmarkEnvironment environment, String table) throws SQLException {
        return environment.scalar("SELECT pg_total_relation_size('" + table + "')");
    }

    static double mib(long bytes) {
        return bytes / 1024.0 / 1024.0;
    }
}
