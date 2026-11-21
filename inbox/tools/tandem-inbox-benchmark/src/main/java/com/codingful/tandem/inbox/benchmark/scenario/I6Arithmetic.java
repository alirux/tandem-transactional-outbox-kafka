package com.codingful.tandem.inbox.benchmark.scenario;

/**
 * The arithmetic of {@code I6} (docs/LLD-benchmark.md §4.2): what the two tables hold after a simulated day,
 * by rule. The scenario checks the counts it measures against these.
 */
public final class I6Arithmetic {

    private I6Arithmetic() {
    }

    /**
     * The marks: one row per order ever seen, never removed.
     *
     * @param day           the simulated day, from 1
     * @param ordersPerDay  the orders of a day
     * @return the rows of the mark table at the end of the day
     */
    public static long markRows(int day, long ordersPerDay) {
        return day * ordersPerDay;
    }

    /**
     * The processed messages table after its cleanup: the events of the last {@code retentionDays} days.
     *
     * @param day            the simulated day, from 1
     * @param ordersPerDay   the orders of a day
     * @param eventsPerOrder the events of an order
     * @param retentionDays  the retention in days
     * @return the rows of the table at the end of the day, after the cleanup
     */
    public static long processedRows(int day, long ordersPerDay, int eventsPerOrder, int retentionDays) {
        return Math.min(day, retentionDays) * ordersPerDay * eventsPerOrder;
    }

    /**
     * The first day on which the marks hold more rows than the processed table, by rule: the marks grow by
     * one row per order per day for ever, the table by {@code eventsPerOrder} rows until it holds
     * {@code retentionDays} days.
     *
     * @param eventsPerOrder the events of an order
     * @param retentionDays  the retention in days
     * @return the day
     */
    public static int overtakeDay(int eventsPerOrder, int retentionDays) {
        return retentionDays * eventsPerOrder + 1;
    }

    /**
     * @param day the simulated day, from 1
     * @return the week the day falls in, from 1
     */
    public static int weekOf(int day) {
        return (day + 6) / 7;
    }
}
