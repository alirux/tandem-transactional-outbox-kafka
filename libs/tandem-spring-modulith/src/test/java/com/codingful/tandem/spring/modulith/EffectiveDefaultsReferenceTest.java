package com.codingful.tandem.spring.modulith;

import static com.codingful.tandem.test.spring.ConfigurationMetadataReference.boundKeys;
import static com.codingful.tandem.test.spring.ConfigurationMetadataReference.resource;
import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.test.reference.ReferenceFile;
import com.codingful.tandem.test.reference.ReferenceValues;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Pins every {@code tandem.*} key the module binds, at the value an application gets when it sets none
 * (LLD-api-stability §8.3). The keys come from the module's generated configuration metadata, so a key
 * added without a line here fails the test.
 */
class EffectiveDefaultsReferenceTest {

    @Test
    void GIVEN_an_application_that_sets_no_tandem_key_WHEN_the_module_starts_THEN_the_effective_defaults_match_their_reference_file() {
        Map<String, String> lines = new TreeMap<>();

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemModulithAutoConfiguration.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    lines.put("tandem.modulith.locked-write",
                            ReferenceValues.of(context.getBean(TandemModulithProperties.class).lockedWrite()));
                });

        assertThat(lines.keySet()).as("a line for every key the module binds, and for no other")
                .containsExactlyInAnyOrderElementsOf(boundKeys(resource(EffectiveDefaultsReferenceTest.class,
                        "/META-INF/spring-configuration-metadata.json")));
        List<String> rendered = new ArrayList<>();
        lines.forEach((key, value) -> rendered.add(key + "=" + value));
        ReferenceFile.of("effective-defaults.txt", EffectiveDefaultsReferenceTest.class).assertMatches(rendered);
    }
}
