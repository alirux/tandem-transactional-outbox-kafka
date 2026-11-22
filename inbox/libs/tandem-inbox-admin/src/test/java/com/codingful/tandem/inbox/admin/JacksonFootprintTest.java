package com.codingful.tandem.inbox.admin;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * No class of the module names a type of a Jackson binding, only its annotations, which Jackson 2 and 3 share
 * (LLD-admin §2.1): a databind type in a bean's signature stopped Tandem's Admin API on every Boot 4 application.
 */
class JacksonFootprintTest {

    @Test
    void theModuleReferencesJacksonAnnotationsOnly() throws IOException, URISyntaxException {
        Path classes = Path.of(TandemInboxAdminAutoConfiguration.class.getProtectionDomain().getCodeSource()
                .getLocation().toURI());
        List<Path> files;
        try (Stream<Path> walk = Files.walk(classes)) {
            files = walk.filter(p -> p.toString().endsWith(".class")).toList();
        }
        assertThat(files).isNotEmpty();
        for (Path file : files) {
            String constants;
            try (InputStream in = Files.newInputStream(file)) {
                constants = new String(in.readAllBytes(), StandardCharsets.ISO_8859_1);
            }
            assertThat(constants).as(file.getFileName().toString())
                    .doesNotContain("com/fasterxml/jackson/databind")
                    .doesNotContain("tools/jackson/databind")
                    .doesNotContain("com/fasterxml/jackson/core/");
        }
    }
}
