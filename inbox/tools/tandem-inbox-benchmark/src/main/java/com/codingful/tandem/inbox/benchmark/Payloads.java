package com.codingful.tandem.inbox.benchmark;

import java.nio.charset.StandardCharsets;

/**
 * The payload of every event, in every scenario: a small JSON object of {@value #SIZE} bytes, the shape
 * of an order event. It carries what the effect needs (the customer and the amount) and the intended
 * time of the event, so a consumer measures latency without a lookup.
 */
public final class Payloads {

    /** The size of a payload in bytes (docs/LLD-benchmark.md §4.1). */
    public static final int SIZE = 128;
    /** The customers: the balance rows the effect updates. */
    public static final int CUSTOMERS = 1_000;

    private static final String PAD = "x".repeat(SIZE);

    private Payloads() {
    }

    /**
     * @param aggregate an aggregate id
     * @return the customer that pays it
     */
    public static String customerOf(String aggregate) {
        return "c" + Math.floorMod(aggregate.hashCode(), CUSTOMERS);
    }

    /**
     * @param customer the customer
     * @param amount   the amount of the event
     * @param t0       the intended time of the event ({@link System#nanoTime()} units), or 0
     * @return the payload, padded to {@value #SIZE} bytes
     */
    public static byte[] json(String customer, long amount, long t0) {
        String head = "{\"customer\":\"" + customer + "\",\"amount\":" + amount + ",\"t0\":" + t0 + ",\"pad\":\"";
        int padding = Math.max(0, SIZE - head.length() - 2);
        return (head + PAD.substring(0, padding) + "\"}").getBytes(StandardCharsets.UTF_8);
    }

    /**
     * What the effect reads out of a payload.
     *
     * @param customer the customer
     * @param amount   the amount
     * @param t0       the intended time, or 0
     */
    public record Parsed(String customer, long amount, long t0) {
    }

    // Tolerant of whitespace and key order: Tandem's relay may re-serialize a JSON payload on its way.
    private static final java.util.regex.Pattern CUSTOMER = java.util.regex.Pattern.compile("\"customer\"\\s*:\\s*\"([^\"]*)\"");
    private static final java.util.regex.Pattern AMOUNT = java.util.regex.Pattern.compile("\"amount\"\\s*:\\s*(-?\\d+)");
    private static final java.util.regex.Pattern T0 = java.util.regex.Pattern.compile("\"t0\"\\s*:\\s*(-?\\d+)");

    /**
     * @param payload a payload built by {@link #json}, possibly re-serialized with other spacing
     * @return its fields
     * @throws IllegalArgumentException when it is not one
     */
    public static Parsed parse(byte[] payload) {
        String text = new String(payload, StandardCharsets.UTF_8);
        java.util.regex.Matcher customer = CUSTOMER.matcher(text);
        java.util.regex.Matcher amount = AMOUNT.matcher(text);
        if (!customer.find() || !amount.find()) {
            throw new IllegalArgumentException("not a benchmark payload: " + text);
        }
        java.util.regex.Matcher t0 = T0.matcher(text);
        return new Parsed(customer.group(1), Long.parseLong(amount.group(1)), t0.find() ? Long.parseLong(t0.group(1)) : 0);
    }
}
