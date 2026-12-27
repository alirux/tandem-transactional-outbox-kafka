package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.test.reference.VectorFile;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Renders {@code schema/write-side/bucket.json} (LLD-write-side-vectors §4.1). The bucket is stored for the
 * life of the data, so the buckets are held here as literals too: a change to the hash fails this test even
 * when it regenerates the file.
 */
class BucketVectorsTest {

    private static final int[] BUCKET_COUNTS = {1, 7, 100, 256, 1000, 32767};

    /** An identifier and its bucket for each of {@link #BUCKET_COUNTS}. Never changed, only added to. */
    private record Identifier(String name, String aggregateId, int... buckets) {
    }

    private static final List<Identifier> IDENTIFIERS = List.of(
            new Identifier("top-bit-set", "order-7", 0, 6, 43, 59, 443, 10583),
            new Identifier("top-bit-clear", "order-42", 0, 0, 4, 212, 4, 14994),
            new Identifier("slash", "customer/8f3a", 0, 5, 84, 80, 984, 32359),
            new Identifier("uuid", "6f1c2b9e-4d0a-4e7b-9a55-0c1d2e3f4a5b", 0, 6, 24, 172, 124, 1098),
            new Identifier("two-byte-character", "città-7", 0, 6, 46, 142, 646, 1427),
            new Identifier("three-byte-characters", "注文-1", 0, 4, 5, 185, 105, 1257),
            new Identifier("four-byte-character", "😀-1", 0, 6, 30, 234, 130, 4983),
            new Identifier("published-hash", "foobar", 0, 4, 52, 232, 352, 2237),
            new Identifier("255-code-points", "é".repeat(255), 0, 2, 37, 25, 737, 7499));

    @Test
    void GIVEN_identifiers_of_every_kind_WHEN_their_buckets_are_computed_THEN_they_are_the_ones_already_stored_and_match_the_vectors() {
        VectorFile file = VectorFile.of("bucket.json", BucketVectorsTest.class, "test")
                .shared("max_bucket_count", RelayConfig.MAX_BUCKET_COUNT);
        for (Identifier identifier : IDENTIFIERS) {
            for (int i = 0; i < BUCKET_COUNTS.length; i++) {
                int bucketCount = BUCKET_COUNTS[i];
                String name = identifier.name() + "-count-" + bucketCount;
                int bucket = BucketHash.bucketFor(identifier.aggregateId(), bucketCount);
                assertThat(bucket).as(name).isEqualTo(identifier.buckets()[i]);
                file.add(name, object(
                        "aggregate_id", identifier.aggregateId(),
                        "bucket_count", bucketCount,
                        "hash", hash(identifier.aggregateId()),
                        "bucket", bucket));
            }
        }

        file.assertMatches();
    }

    @Test
    void GIVEN_the_published_values_of_the_hash_WHEN_the_vectors_state_a_hash_THEN_it_is_computed_the_same_way() {
        assertThat(hash("")).isEqualTo("cbf29ce484222325");
        assertThat(hash("a")).isEqualTo("af63dc4c8601ec8c");
        assertThat(hash("foobar")).isEqualTo("85944171f73967e8");
    }

    /** FNV-1a on 64 bits of the UTF-8 bytes, unsigned: the value before it is reduced to a bucket. */
    private static String hash(String aggregateId) {
        long hash = 0xcbf29ce484222325L;
        for (byte b : aggregateId.getBytes(StandardCharsets.UTF_8)) {
            hash = (hash ^ (b & 0xff)) * 0x100000001b3L;
        }
        return String.format("%016x", hash);
    }
}
