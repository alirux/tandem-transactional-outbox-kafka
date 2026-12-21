package com.codingful.tandem.inbox.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** What the host record says about the processes of the machine: it is committed with the results. */
class HostStateTest {

    private static final String PRIVATE_APPLICATION = "Private Notes";
    private static final String USER = "someone";

    @Test
    void GIVEN_personal_applications_running_WHEN_the_host_is_recorded_THEN_only_their_total_is_written() {
        String recorded = HostState.processes("""
                 %%CPU %%MEM COMM
                  7.5  1.0 /Applications/%1$s.app/Contents/MacOS/%1$s
                 30.0  2.0 /Users/%2$s/Library/Application Support/tool/bin/tool
                """.formatted(PRIVATE_APPLICATION, USER));

        assertThat(recorded).doesNotContain(PRIVATE_APPLICATION, USER, "tool", "/")
                .contains("37.5% cpu in 2 other processes, the busiest 30.0%");
    }

    @Test
    void GIVEN_system_daemons_that_disturb_a_run_WHEN_the_host_is_recorded_THEN_they_are_named_busiest_first() {
        String recorded = HostState.processes("""
                  2.0  0.1 /usr/libexec/syspolicyd
                 93.0  4.0 /System/Library/PrivateFrameworks/MediaAnalysis.framework/mediaanalysisd
                """);

        assertThat(recorded).containsSubsequence("93.0% cpu", "mediaanalysisd", "2.0% cpu", "syspolicyd")
                .contains("0.0% cpu in 0 other processes");
    }

    @Test
    void GIVEN_a_host_that_writes_decimals_with_a_comma_WHEN_it_is_recorded_THEN_the_figures_are_read() {
        assertThat(HostState.processes(" 12,5  0,3 java\n")).contains("12.5% cpu   0.3% mem  java");
    }

    @Test
    void GIVEN_no_process_list_WHEN_the_host_is_recorded_THEN_the_record_says_so() {
        assertThat(HostState.processes("(ps: No such file or directory)\n")).isEqualTo("processes: not available\n");
    }
}
