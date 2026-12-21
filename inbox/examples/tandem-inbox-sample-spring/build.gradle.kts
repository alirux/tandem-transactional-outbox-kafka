plugins {
    application
}

application {
    mainClass.set("com.codingful.tandem.inbox.sample.spring.SampleSpringApplication")
}

description = "Tandem and Tandem Inbox together on Spring Boot: a runnable example (not published)"

dependencies {
    // The consumer side: Tandem Inbox's Spring Kafka tier, always the code of this commit. It brings the
    // Spring tier, the Kafka adapter, the core and the JDBC adapter; Spring itself is the application's.
    implementation(project(":tandem-inbox-spring-kafka"))

    // The Spring Boot runtime this leaf application runs on: real dependencies, from the Boot BOM of the
    // lowest line the libraries support. The BOM manages kafka-clients and Testcontainers too, but the
    // project's own constraints (kafka-clients 3.9.x through Tandem Inbox, Testcontainers 1.21.x below)
    // are higher, and Gradle takes the highest version of a module across the platforms.
    implementation(platform(libs.spring.boot.dependencies))
    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation(libs.spring.kafka)

    // The producer side: Tandem's Spring modules from Maven Central, never the outbox's working tree. The relay module
    // wires whichever transport is on the classpath, so the application names Kafka.
    implementation(platform(libs.tandem.bom))
    implementation(libs.tandem.spring.producer)
    implementation(libs.tandem.spring.relay)
    implementation(libs.tandem.kafka)
    // [DEMO-ONLY] Only for the schema script Tandem ships (tandem/schema/postgres/tandem-baseline.sql).
    implementation("com.codingful:tandem-test")

    // [DEMO-ONLY] PostgreSQL and Kafka in Docker, so the example needs nothing installed.
    implementation(platform(libs.testcontainers.bom))
    implementation(libs.testcontainers.postgresql)
    implementation(libs.testcontainers.kafka)
    implementation(libs.postgresql)
}

// The live mode (run.sh --live) reads the operator's commands from the terminal.
tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}
