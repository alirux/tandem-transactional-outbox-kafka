package com.codingful.tandem.spring.modulith;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The IDE shows a property's description from the generated metadata, which the annotation processor cannot
 * fill from a record's {@code @param} tags. The hand-written additional metadata supplies them, and this
 * keeps every bound key covered as the contract grows.
 */
class ConfigurationMetadataTest {

    @Test
    void GIVEN_the_bound_property_contract_WHEN_the_ide_metadata_is_read_THEN_every_key_has_a_description()
            throws Exception {
        try (InputStream metadata = getClass().getResourceAsStream("/META-INF/spring-configuration-metadata.json")) {
            List<String> undocumented = new ArrayList<>();
            List<String> keys = new ArrayList<>();
            for (JsonNode property : JsonMapper.shared().readTree(metadata).get("properties")) {
                keys.add(property.get("name").asString());
                if (!property.hasNonNull("description") || property.get("description").asString().isBlank()) {
                    undocumented.add(property.get("name").asString());
                }
            }
            assertThat(keys).isNotEmpty();
            assertThat(undocumented).as("keys without a description").isEmpty();
        }
    }
}
