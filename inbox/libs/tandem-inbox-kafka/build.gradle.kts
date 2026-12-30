description = "Tandem Inbox Kafka adapter: reads Tandem's CloudEvents records and commits offsets after the transaction"

dependencies {
    api(project(":tandem-inbox-core"))
    api(libs.kafka.clients)
    // For the MDC around the handler (docs/LLD-observability.md section 5); kafka-clients already brings it.
    implementation(libs.slf4j.api)
    // Minimums for what kafka-clients brings, so that an application does not inherit a flagged version. They add
    // no dependency. Each goes once kafka-clients brings that version itself.
    constraints {
        api(libs.lz4.java) {
            because("CVE remediation: lz4-java below 1.11.4 carries advisories")
        }
        api(libs.snappy.java) {
            because("CVE remediation: snappy-java below 1.1.10.9 carries advisories")
        }
    }

    testImplementation(project(":tandem-inbox-jdbc"))
    testImplementation(project(":tandem-inbox-test"))
    testRuntimeOnly(libs.logback.classic)   // a real MDC adapter: slf4j-simple's MDC does nothing
    // Real Tandem events, produced by a released Tandem from Maven Central.
    testImplementation(platform(libs.tandem.bom))
    testImplementation(libs.tandem.jdbc)
    testImplementation(libs.tandem.kafka)
    // Tandem's own schema (tandem/schema/postgres/tandem-baseline.sql), applied next to the inbox schema.
    testImplementation("com.codingful:tandem-test")
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
    testRuntimeOnly(libs.postgresql)
    // GPLv2 with an exception: tests only (HLD-mysql section 7).
    testImplementation(libs.mysql.connector)
}
