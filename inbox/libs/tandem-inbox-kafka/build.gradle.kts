description = "Tandem Inbox Kafka adapter: reads Tandem's CloudEvents records and commits offsets after the transaction"

dependencies {
    api(project(":tandem-inbox-core"))
    api(libs.kafka.clients)
    // For the MDC around the handler (docs/LLD-observability.md section 5); kafka-clients already brings it.
    implementation(libs.slf4j.api)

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
}
