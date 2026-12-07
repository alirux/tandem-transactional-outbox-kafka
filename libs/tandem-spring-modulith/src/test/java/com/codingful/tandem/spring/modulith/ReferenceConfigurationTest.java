package com.codingful.tandem.spring.modulith;

import static com.codingful.tandem.test.spring.ConfigurationMetadataReference.boundKeys;
import static com.codingful.tandem.test.spring.ConfigurationMetadataReference.referencedKeys;
import static com.codingful.tandem.test.spring.ConfigurationMetadataReference.resource;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Keeps the shipped reference configuration a faithful rendering of the property contract
 * (LLD-spring-config §2.4): it may neither list a key the module does not bind nor omit one it does.
 */
class ReferenceConfigurationTest {

    private final String metadata = resource(
            ReferenceConfigurationTest.class, "/META-INF/spring-configuration-metadata.json");
    private final String reference = resource(ReferenceConfigurationTest.class, "/tandem-modulith-reference.yml");

    @Test
    void GIVEN_the_bound_property_contract_WHEN_compared_with_the_reference_THEN_every_key_is_documented() {
        assertThat(boundKeys(metadata)).isNotEmpty().allSatisfy(key -> assertThat(reference).contains(key));
    }

    @Test
    void GIVEN_the_reference_WHEN_compared_with_the_bound_property_contract_THEN_it_invents_no_key() {
        List<String> bound = boundKeys(metadata);

        assertThat(referencedKeys(reference)).isNotEmpty().allSatisfy(key ->
                assertThat(bound).as("key %s is documented but bound by nothing", key)
                        .anySatisfy(boundKey -> assertThat(boundKey).startsWith(key)));
    }
}
