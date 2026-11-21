package com.codingful.tandem.inbox.benchmark;

import java.util.Locale;

/**
 * One line of {@code results.csv} (without the scenario, which the writer adds).
 *
 * @param variant the variant of the scenario, or {@code -}
 * @param metric  what is measured
 * @param value   the value, formatted with a dot as the decimal separator
 * @param unit    its unit, or {@code -}
 */
public record Row(String variant, String metric, String value, String unit) {

    /**
     * @param variant the variant
     * @param metric  the metric
     * @param value   a number
     * @param unit    the unit
     * @return the row
     */
    public static Row of(String variant, String metric, long value, String unit) {
        return new Row(variant, metric, Long.toString(value), unit);
    }

    /**
     * @param variant the variant
     * @param metric  the metric
     * @param value   a number, written with up to three decimals
     * @param unit    the unit
     * @return the row
     */
    public static Row of(String variant, String metric, double value, String unit) {
        return new Row(variant, metric, String.format(Locale.ROOT, "%.3f", value), unit);
    }

    /**
     * @param variant the variant
     * @param metric  the metric
     * @param value   a text
     * @param unit    the unit
     * @return the row
     */
    public static Row of(String variant, String metric, String value, String unit) {
        return new Row(variant, metric, value, unit);
    }
}
