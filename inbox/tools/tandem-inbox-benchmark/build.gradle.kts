plugins {
    application
}

application {
    mainClass.set("com.codingful.tandem.inbox.benchmark.LoadTestRunner")
}

description = "Tandem Inbox load and correctness benchmark harness (not published): docs/LLD-benchmark.md"

// JDK 25, not the project-wide 17 (docs/LLD-benchmark.md section 1): virtual threads for the driver, and
// no pinning on blocking JDBC (JEP 491). Safe because nothing here is published: it depends on the
// Java 17 artifacts of the repository unchanged.
configure<JavaPluginExtension> {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(25))
    }
}

dependencies {
    // The code under test: always the code of this commit.
    implementation(project(":tandem-inbox-core"))
    implementation(project(":tandem-inbox-jdbc"))
    implementation(project(":tandem-inbox-kafka"))
    implementation(project(":tandem-inbox-spring"))
    implementation(project(":tandem-inbox-spring-kafka"))
    implementation(project(":tandem-inbox-micrometer"))
    implementation(project(":tandem-inbox-tracing-otel"))
    // RecordingMetrics, the counts of the inbox as the scenarios compare them with what the driver injected.
    implementation(project(":tandem-inbox-test"))

    // The Spring scenarios run on the Spring Boot 4 line (docs/LLD-benchmark.md section 8, decision 5). The
    // Boot BOM aligns Spring, Spring Kafka and the Kafka client; Boot 4 split its autoconfigurations into
    // modules (see the catalog comments).
    implementation(platform(libs.spring.boot.dependencies.v4))
    implementation("org.springframework.boot:spring-boot-starter")
    implementation(libs.spring.boot.autoconfigure)
    implementation(libs.spring.boot.jdbc)
    implementation(libs.spring.boot.transaction)
    implementation(libs.spring.boot.kafka)
    implementation(libs.spring.tx)
    implementation(libs.spring.jdbc)
    implementation(libs.spring.kafka)

    // The producer side: a released Tandem from Maven Central, never the outbox's working tree. Only the package
    // `producer` uses it.
    implementation(platform(libs.tandem.bom))
    implementation(libs.tandem.jdbc)
    implementation(libs.tandem.kafka)
    implementation(libs.tandem.tracing.otel)
    // Only for the schema script Tandem ships (tandem/schema/postgres/tandem-baseline.sql).
    implementation("com.codingful:tandem-test")

    // The OpenTelemetry SDK with an exporter into memory, for the observed variant and for E4.
    implementation(platform(libs.opentelemetry.bom))
    implementation(libs.opentelemetry.sdk)
    implementation(libs.opentelemetry.sdk.testing)

    implementation(libs.hdrhistogram)
    implementation(libs.hikaricp)

    // PostgreSQL, MySQL and Kafka in Docker.
    implementation(platform(libs.testcontainers.bom))
    implementation(libs.testcontainers.postgresql)
    implementation(libs.testcontainers.mysql)
    implementation(libs.testcontainers.kafka)
    implementation(libs.kafka.clients)
    implementation(libs.postgresql)
    // GPLv2 with an exception: not redistributed, nothing here is published.
    implementation(libs.mysql.connector)
}

// The run of the harness: ./gradlew :tandem-inbox-benchmark:loadTest --args="--smoke I1,I3"
tasks.register<JavaExec>("loadTest") {
    description = "Runs the benchmark harness (LoadTestRunner). Requires Docker."
    group = "verification"
    mainClass.set("com.codingful.tandem.inbox.benchmark.LoadTestRunner")
    classpath = sourceSets["main"].runtimeClasspath
    standardOutput = System.out
    errorOutput = System.err
    // The results go under build/benchmark of this module, whatever the directory Gradle runs from.
    workingDir = projectDir
}
