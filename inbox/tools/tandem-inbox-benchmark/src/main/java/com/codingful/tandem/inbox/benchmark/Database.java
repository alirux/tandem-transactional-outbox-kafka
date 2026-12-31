package com.codingful.tandem.inbox.benchmark;

import java.util.Locale;

/** The consumer's database of a run, {@code --database} (docs/LLD-benchmark.md §2). */
public enum Database {
    /** PostgreSQL, the default. */
    POSTGRES,
    /** MySQL 8.4: the scenarios of the inbox alone. */
    MYSQL;

    /** @return the name in the options, the rows and the time series */
    public String label() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * @param label a value of {@code --database}
     * @return the database
     * @throws IllegalArgumentException for any other value
     */
    static Database of(String label) {
        for (Database database : values()) {
            if (database.label().equals(label)) {
                return database;
            }
        }
        throw new IllegalArgumentException("unknown database: " + label + " (known: postgres, mysql)");
    }
}
