package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Renders {@code schema/write-side/dataschema.json} (LLD-write-side-vectors §4.5). The verdict of the grammar
 * is written by hand, from HLD-write-side-sdks §4.4 and RFC 3986: only the writer's own is computed. A value
 * the grammar accepts and the writer refuses is a row an SDK writes and the relay cannot publish.
 */
class DataSchemaVectorsTest {

    private enum Grammar { ACCEPT, REFUSE }

    private record Value(String name, String value, Grammar grammar) {
    }

    private static final List<Value> VALUES = List.of(
            accept("empty", ""),
            accept("https-url", "https://example.com/schemas/order.json"),
            accept("urn", "urn:example:order:v1"),
            accept("relative-path", "schemas/order.json"),
            accept("absolute-path", "/schemas/order.json"),
            accept("dot-segments", "../schemas/./order.json"),
            accept("network-path", "//example.com/order.json"),
            accept("query-alone", "?version=1"),
            accept("fragment-alone", "#/definitions/order?x"),
            accept("query-with-slash-and-question-mark", "http://example.com/?a=/b?c"),
            accept("empty-authority-with-path", "file:///schema.json"),
            accept("empty-authority-with-query", "http://?version=1"),
            accept("empty-authority-with-empty-query", "http://?"),
            accept("scheme-with-rootless-path", "mailto:team@example.com"),
            accept("scheme-with-absolute-path", "file:/schema.json"),
            accept("scheme-with-query-alone", "x:?q"),
            accept("percent-encoded-path", "http://example.com/a%20b"),
            accept("percent-encoded-host", "http://ex%41mple.com/"),
            accept("every-other-path-character", "http://example.com/-._~!$&'()*+,;=:@"),
            accept("colon-after-the-first-segment", "schemas/order:v1"),
            accept("user-info", "http://user:pw@example.com/"),
            accept("host-with-underscore", "http://ex_ample.com/"),
            accept("host-empty-with-port", "http://:80/x"),
            accept("port-empty", "http://example.com:/x"),
            accept("port-65535", "http://example.com:65535/"),
            accept("ipv6-host", "http://[2001:db8::1]/"),
            accept("ipv6-host-with-ipv4-tail", "http://[::ffff:192.0.2.1]/"),
            accept("ipv6-host-port-65535", "http://[::1]:65535/"),
            accept("ipv6-host-port-with-leading-zeros", "http://[::1]:000000000000080/"),
            accept("query-empty", "?"),
            accept("fragment-empty", "#"),
            accept("empty-authority-with-relative-looking-path", "///a"),
            accept("scheme-with-every-character", "a+b-c.1:x"),
            accept("scheme-in-upper-case", "HTTP://example.com/"),
            accept("ipv6-host-unspecified", "http://[::]/"),
            accept("ipv6-host-compressing-one-group", "http://[1:2:3:4:5:6:7::]/"),
            accept("authority-alone", "http://example.com"),
            accept("user-info-empty", "http://@/"),
            accept("double-slash-in-path", "a//b"),
            accept("scheme-with-empty-query", "x:?"),
            accept("query-with-every-other-character", "?-._~!$&'()*+,;=:@"),
            accept("percent-encoded-in-lower-case", "http://example.com/%c3%a9"),
            accept("percent-encoded-user-info", "http://a%20b@example.com/"),
            accept("percent-encoded-query", "?a%20b"),
            accept("percent-encoded-fragment", "#a%20b"),
            accept("ipv6-host-in-upper-case", "http://[ABCD::]/"),
            accept("ipv6-host-after-user-info", "http://user@[::1]/"),
            accept("ipv6-host-with-empty-port", "http://[::1]:/"),
            accept("ipv6-host-without-scheme", "//[::1]/"),

            // The narrowing rules.
            refuse("scheme-alone", "mailto:"),
            refuse("one-letter-scheme-alone", "a:"),
            refuse("scheme-then-fragment", "x:#f"),
            refuse("empty-authority-alone", "//"),
            refuse("scheme-and-empty-authority-alone", "http://"),
            refuse("empty-authority-then-fragment", "http://#f"),
            refuse("ip-future-host", "http://[v1.a]/"),
            refuse("port-65536", "http://example.com:65536/"),
            refuse("port-too-long-for-an-integer", "http://example.com:99999999999/"),
            refuse("ipv6-host-port-65536", "http://[::1]:65536/"),
            refuse("ipv6-host-port-too-long-for-an-integer", "http://[::1]:99999999999/"),

            // Outside RFC 3986, although a standard library's URL parser usually accepts them.
            refuse("space-in-path", "http://example.com/a b"),
            refuse("space-in-relative-path", "schema v1"),
            refuse("two-fragments", "a#b#c"),
            refuse("braces", "http://example.com/{v}"),
            refuse("vertical-bar", "http://example.com/|"),
            refuse("caret", "http://example.com/^"),
            refuse("backtick", "http://example.com/`"),
            refuse("double-quotes", "http://example.com/\"q\""),
            refuse("angle-brackets", "http://example.com/<x>"),
            refuse("windows-share", "\\\\server\\share"),
            refuse("windows-path", "C:\\schemas\\order.json"),
            refuse("no-break-space-in-path", "http://example.com/\u00A0"),
            refuse("line-separator-in-path", "http://example.com/\u2028"),
            refuse("trailing-newline", "http://example.com/\n"),
            refuse("bracket-in-relative-path", "a[b"),
            refuse("brackets-in-path", "http://h/[x]"),
            refuse("brackets-in-path-like-ip-future", "http://example.com/[v1]"),

            // Outside RFC 3986, although the Java writer accepts them.
            refuse("non-ascii-path", "http://example.com/ü"),
            refuse("port-not-a-number", "http://example.com:abc/"),
            refuse("brackets-in-query", "http://example.com/?x[0]=1"),
            refuse("ipv6-host-with-zone", "http://[fe80::1%25en0]/"),

            refuse("tab", "a\tb"),
            refuse("space-in-host", "http://exa mple.com/"),
            refuse("percent-without-digits", "http://example.com/%"),
            refuse("percent-with-other-characters", "http://example.com/%zz"),
            refuse("colon-alone", ":"),
            refuse("scheme-starting-with-a-digit", "1abc:def"),
            refuse("ipv6-host-not-closed", "http://[::1/"),
            refuse("ipv6-host-empty", "http://[]/"),
            refuse("ipv6-host-too-few-groups", "http://[1:2:3]/"),
            refuse("ipv6-host-too-many-groups", "http://[1:2:3:4:5:6:7:8:9]/"),
            refuse("ipv6-host-compressing-nothing", "http://[1:2:3:4:5:6:7::8]/"),
            refuse("ipv6-host-group-of-five-digits", "http://[12345::]/"),
            refuse("ipv6-host-ipv4-tail-out-of-range", "http://[::256.0.0.1]/"),
            refuse("ipv6-host-followed-by-text", "http://[::1]x/"),
            refuse("ipv6-host-port-of-other-digits", "http://[::1]:\u0668\u0660/"),
            refuse("space-in-query", "?a b"),
            refuse("space-in-fragment", "#a b"),
            refuse("non-ascii-query", "?é"),
            refuse("non-ascii-fragment", "#é"),
            refuse("percent-without-digits-in-query", "?%zz"),
            refuse("percent-without-digits-in-fragment", "#%zz"),
            refuse("percent-with-one-digit", "http://example.com/%4"),
            refuse("space-in-user-info", "http://a b@example.com/"),
            refuse("brace-in-host", "http://a{b/"),
            refuse("non-ascii-host", "http://é/"),
            refuse("delete-in-path", "http://example.com/\u007F"),
            refuse("control-character-in-path", "http://example.com/\u0001"),
            refuse("underscore-in-scheme", "a_b:x"),
            refuse("percent-encoded-scheme", "x%41y:00"),
            refuse("space-alone", " "),
            refuse("percent-without-digits-in-host", "http://h%zz/"),
            refuse("ipv6-host-ipv4-tail-with-leading-zero", "http://[::01.2.3.4]/"),
            refuse("brace-in-query", "?a{b"),
            refuse("brackets-in-fragment", "#a[0]"),
            refuse("brace-in-user-info", "http://a{b@example.com/"),
            refuse("vertical-bar-in-host", "http://a|b/"),
            refuse("non-ascii-user-info", "http://ü@example.com/"),
            refuse("two-user-infos", "http://a@b@example.com/"),
            refuse("control-character-in-query", "?\u0001"),
            refuse("delete-in-fragment", "#\u007F"),
            refuse("non-ascii-scheme", "é:x"),
            refuse("port-65536-without-scheme", "//example.com:65536/"),
            refuse("ipv6-host-compressed-twice", "http://[1::2::3]/"));

    @Test
    void GIVEN_schema_addresses_with_their_verdict_in_the_contract_WHEN_the_writer_checks_them_THEN_it_accepts_every_one_the_contract_does_and_matches_the_vectors() {
        VectorFile file = VectorFile.of("dataschema.json", DataSchemaVectorsTest.class, "test");
        for (Value value : VALUES) {
            boolean accepted = acceptedByTheWriter(value.value());
            assertThat(accepted || value.grammar() == Grammar.REFUSE)
                    .as("%s: accepted by the grammar, refused by the writer", value.name())
                    .isTrue();
            file.add(value.name(), object(
                    "value", value.value(),
                    "grammar", verdict(value.grammar() == Grammar.ACCEPT),
                    "java", verdict(accepted)));
        }

        file.assertMatches();
    }

    @Test
    void GIVEN_generated_schema_addresses_WHEN_the_contract_accepts_one_THEN_the_writer_accepts_it_too() {
        // The expression decides which generated values count, so it has to agree with the verdicts written by hand.
        assertThat(VALUES).allSatisfy(value -> assertThat(GeneratedValues.GRAMMAR.matcher(value.value()).matches())
                .as(value.name()).isEqualTo(value.grammar() == Grammar.ACCEPT));

        List<String> inTheGrammar = new GeneratedValues(20_261_227).take(200_000).stream()
                .filter(value -> GeneratedValues.GRAMMAR.matcher(value).matches())
                .toList();

        assertThat(inTheGrammar).hasSizeGreaterThan(20_000)
                .anyMatch(value -> value.matches(".*\\[[0-9a-f:.]+]:0\\d{11,}.*"));
        assertThat(inTheGrammar.stream().filter(value -> !acceptedByTheWriter(value)).distinct().limit(20))
                .as("accepted by the grammar, refused by the writer")
                .isEmpty();
    }

    private static boolean acceptedByTheWriter(String dataSchema) {
        try {
            JdbcOutboxRepository.requirePublishable(
                    VectorMessage.order().header(TandemHeaders.DATA_SCHEMA, dataSchema).build());
            return true;
        } catch (IllegalArgumentException refused) {
            return false;
        }
    }

    private static String verdict(boolean accepted) {
        return accepted ? "accept" : "refuse";
    }

    private static Value accept(String name, String value) {
        return new Value(name, value, Grammar.ACCEPT);
    }

    private static Value refuse(String name, String value) {
        return new Value(name, value, Grammar.REFUSE);
    }

    /** Values made of the grammar's symbols, most of them close to it and many inside it. */
    private static final class GeneratedValues {

        private static final String HEX = "[0-9A-Fa-f]";
        private static final String ESCAPED = "%" + HEX + "{2}";
        private static final String SUB_DELIMS = "!$&'()*+,;=";
        private static final String NAME = "A-Za-z0-9._~" + SUB_DELIMS;
        private static final String SEGMENT = "(?:[" + NAME + ":@-]++|" + ESCAPED + ")*+";
        private static final String FIRST_SEGMENT = "(?:[" + NAME + ":@-]|" + ESCAPED + ")" + SEGMENT;
        private static final String FIRST_SEGMENT_NO_COLON =
                "(?:[" + NAME + "@-]++|" + ESCAPED + ")(?:[" + NAME + "@-]++|" + ESCAPED + ")*+(?!:)";
        private static final String QUERY = "(?:[" + NAME + ":@/?-]++|" + ESCAPED + ")*+";
        private static final String SEGMENTS = "(?:/" + SEGMENT + ")*+";
        private static final String ABSOLUTE = "/(?:" + FIRST_SEGMENT + SEGMENTS + ")?";

        private static final String H16 = HEX + "{1,4}";
        private static final String OCTET = "(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])";
        private static final String LS32 = "(?:" + H16 + ":" + H16 + "|" + OCTET + "(?:\\." + OCTET + "){3})";
        private static final String IPV6 = "(?:"
                + "(?:" + H16 + ":){6}" + LS32
                + "|::(?:" + H16 + ":){5}" + LS32
                + "|(?:" + H16 + ")?::(?:" + H16 + ":){4}" + LS32
                + "|(?:(?:" + H16 + ":){0,1}" + H16 + ")?::(?:" + H16 + ":){3}" + LS32
                + "|(?:(?:" + H16 + ":){0,2}" + H16 + ")?::(?:" + H16 + ":){2}" + LS32
                + "|(?:(?:" + H16 + ":){0,3}" + H16 + ")?::" + H16 + ":" + LS32
                + "|(?:(?:" + H16 + ":){0,4}" + H16 + ")?::" + LS32
                + "|(?:(?:" + H16 + ":){0,5}" + H16 + ")?::" + H16
                + "|(?:(?:" + H16 + ":){0,6}" + H16 + ")?::)";
        private static final String USER_INFO = "(?:[" + NAME + ":-]++|" + ESCAPED + ")*+@";
        private static final String HOST = "(?:\\[" + IPV6 + "]|(?:[" + NAME + "-]++|" + ESCAPED + ")*+)";
        private static final String PORT = "0*+(?:6553[0-5]|655[0-2][0-9]|65[0-4][0-9]{2}|6[0-4][0-9]{3}"
                + "|[1-5][0-9]{4}|[1-9][0-9]{0,3})?";
        private static final String AUTHORITY =
                "//(?=[^#])(?:" + USER_INFO + ")?" + HOST + "(?::" + PORT + ")?" + SEGMENTS;

        /** The {@code URI-reference} of RFC 3986 with the four narrowing rules of HLD-write-side-sdks §4.4. */
        static final Pattern GRAMMAR = Pattern.compile("(?:"
                + "[A-Za-z][A-Za-z0-9+.-]*+:(?=[^#])(?:" + AUTHORITY + "|" + ABSOLUTE + "|" + FIRST_SEGMENT + SEGMENTS + ")?"
                + "|(?:" + AUTHORITY + "|" + ABSOLUTE + "|" + FIRST_SEGMENT_NO_COLON + SEGMENTS + ")?"
                + ")(?:\\?" + QUERY + ")?(?:#" + QUERY + ")?");

        private static final List<String> SCHEMES = List.of("http:", "urn:", "x:", "a+b-c.1:", "1a:", ":");
        private static final List<String> HOSTS = List.of("", "example.com", "192.0.2.1", "999.1.1.1", "ex%41mple",
                "a_b", "-", "!$&'()*+,;=", "[::1]", "[::]", "[1:2:3:4:5:6:7:8]", "[1:2:3:4:5:6:7::]", "[::2:3:4:5:6:7:8]",
                "[1::8]", "[::ffff:192.0.2.1]", "[1:2:3:4:5:6:192.0.2.1]", "[1::192.0.2.1]", "[::256.0.0.1]",
                "[1:2:3:4:5:6:7:8:9]", "[1::2::3]", "[ABCD::ef01]", "[v1.a]");
        private static final List<String> USERS = List.of("@", "user@", "user:pw@", "us%41er@", "!$&'()*+,;=:@", ":@");
        private static final List<String> SYMBOLS = List.of("a", "Z", "0", "9", "-", ".", "_", "~", "!", "$", "&", "'",
                "(", ")", "*", "+", ",", ";", "=", ":", "@", "/", "//", "?", "#", "%41", "%e2", "%", "[", "]", "[::1]",
                "..", "http", "65535");

        private final Random random;

        GeneratedValues(long seed) {
            this.random = new Random(seed);
        }

        List<String> take(int count) {
            List<String> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add(random.nextInt(4) == 0 ? symbols(8) : assembled());
            }
            return values;
        }

        private String assembled() {
            StringBuilder value = new StringBuilder();
            if (random.nextInt(3) > 0) {
                value.append(any(SCHEMES));
            }
            if (random.nextInt(3) > 0) {
                value.append("//");
                if (random.nextInt(3) == 0) {
                    value.append(any(USERS));
                }
                value.append(any(HOSTS));
                if (random.nextBoolean()) {
                    value.append(':').append(port());
                }
            }
            if (random.nextBoolean()) {
                value.append('/');
            }
            value.append(symbols(4));
            if (random.nextInt(3) == 0) {
                value.append('?').append(symbols(3));
            }
            if (random.nextInt(3) == 0) {
                value.append('#').append(symbols(3));
            }
            return value.toString();
        }

        /** Empty, in range, around the bound, or a run of digits too long for an integer or a long. */
        private String port() {
            return switch (random.nextInt(5)) {
                case 0 -> "";
                case 1 -> Integer.toString(random.nextInt(65_536));
                case 2 -> Integer.toString(65_530 + random.nextInt(12));
                case 3 -> "0".repeat(random.nextInt(40)) + random.nextInt(65_536);
                default -> digits(1 + random.nextInt(40));
            };
        }

        private String digits(int length) {
            StringBuilder digits = new StringBuilder();
            for (int i = 0; i < length; i++) {
                digits.append(random.nextInt(10));
            }
            return digits.toString();
        }

        private String symbols(int max) {
            StringBuilder symbols = new StringBuilder();
            for (int i = random.nextInt(max + 1); i > 0; i--) {
                symbols.append(any(SYMBOLS));
            }
            return symbols.toString();
        }

        private String any(List<String> values) {
            return values.get(random.nextInt(values.size()));
        }
    }
}
