description = "Tandem Inbox core: the deduplication decision, the ports and the handler contract (zero runtime dependencies)"

// Invariant, as in tandem-core: no external runtime dependencies, JDK only. The in-memory store that
// lets this logic be tested without a database lives here too.

dependencies {
    // Test-only edge: tandem-inbox-test depends on core, but nothing in main depends on it.
    testImplementation(project(":tandem-inbox-test"))
}
