plugins {
    application
}

application {
    mainClass.set("com.codingful.tandem.inbox.sample.SampleApplication")
}

description = "Tandem and Tandem Inbox together on plain Java: a runnable example (not published)"

dependencies {
    // The consumer side: Tandem Inbox, always the code of this commit.
    implementation(project(":tandem-inbox-core"))
    implementation(project(":tandem-inbox-jdbc"))
    implementation(project(":tandem-inbox-kafka"))

    // The producer side: a released Tandem from Maven Central, never the outbox's working tree.
    implementation(platform(libs.tandem.bom))
    implementation(libs.tandem.jdbc)
    implementation(libs.tandem.kafka)
    // [DEMO-ONLY] Only for the schema script Tandem ships (tandem/schema/postgres/tandem-baseline.sql).
    implementation("com.codingful:tandem-test")

    // [DEMO-ONLY] PostgreSQL and Kafka in Docker, so the example needs nothing installed.
    implementation(platform(libs.testcontainers.bom))
    implementation(libs.testcontainers.postgresql)
    implementation(libs.testcontainers.kafka)
    implementation(libs.postgresql)

    // A real SLF4J binding: this is a leaf application, not a library. Same version as the catalog's slf4j.
    runtimeOnly(libs.slf4j.simple)
}
