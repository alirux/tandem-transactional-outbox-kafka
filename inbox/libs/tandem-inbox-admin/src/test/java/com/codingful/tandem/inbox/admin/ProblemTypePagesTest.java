package com.codingful.tandem.inbox.admin;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.admin.internal.Problems;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Every problem type has its page, and every page a problem type (HLD-admin §3): the slugs of the contract, of
 * the code and of {@code site-section/inbox/problems/} are the same set.
 */
class ProblemTypePagesTest {

    private static final Pattern TYPE = Pattern.compile("https://tandem\\.codingful\\.com/inbox/problems/([a-z0-9-]+)");

    @Test
    void theContractTheCodeAndTheSiteNameTheSameProblemTypes() throws IOException {
        Set<String> contract = new TreeSet<>();
        Matcher matcher = TYPE.matcher(Files.readString(OpenApiConformance.CONTRACT));
        while (matcher.find()) {
            contract.add(matcher.group(1));
        }
        contract.remove("slug");
        Set<String> code = Arrays.stream(Problems.values()).map(Problems::slug).collect(Collectors.toCollection(TreeSet::new));
        Path problems = OpenApiConformance.locate("site-section/inbox/problems");
        Set<String> pages;
        try (Stream<Path> dirs = Files.list(problems)) {
            pages = dirs.filter(dir -> Files.isRegularFile(dir.resolve("index.html")))
                    .map(dir -> dir.getFileName().toString()).collect(Collectors.toCollection(TreeSet::new));
        }
        assertThat(code).as("the problem types of the code").isEqualTo(contract);
        assertThat(pages).as("the pages of site-section/inbox/problems").isEqualTo(contract);
        for (String slug : pages) {
            String page = Files.readString(problems.resolve(slug).resolve("index.html"));
            assertThat(page).as(slug).contains("https://tandem.codingful.com/inbox/problems/" + slug);
        }
    }
}
