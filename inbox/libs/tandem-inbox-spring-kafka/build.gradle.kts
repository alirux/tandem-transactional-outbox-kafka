description = "Tandem Inbox on Spring Kafka: the record to delivery mapping, the listener binder and the default error handler"

dependencies {
    api(project(":tandem-inbox-spring"))
    api(project(":tandem-inbox-kafka"))

    // Spring is compile-only so that no Spring version reaches the published POM (docs/LLD-spring.md
    // section 1); the application brings its own Boot and spring-kafka.
    compileOnly(platform(libs.spring.boot.dependencies))
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.spring.tx)
    compileOnly(libs.spring.kafka)
    // Spring Boot always ships SLF4J; declaring it compile-only adds nothing to the footprint.
    compileOnly(libs.slf4j.api)

    testImplementation(platform(libs.spring.boot.dependencies))
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.spring.tx)
    testImplementation(libs.spring.jdbc)
    testImplementation(libs.spring.kafka)
    testImplementation(libs.slf4j.api)
    testImplementation(project(":tandem-inbox-jdbc"))
    testImplementation(project(":tandem-inbox-test"))
    // Real Tandem events, produced by a released Tandem from Maven Central (never the outbox's working tree).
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
    // A real MDC adapter for the end to end test (docs/LLD-observability.md section 6.3); quiet by logback-test.xml.
    testRuntimeOnly(libs.logback.classic)
}

// ---------------------------------------------------------------------------------------------------
// Three-line compatibility matrix (docs/LLD-spring.md section 1), as in tandem-inbox-spring.
// ---------------------------------------------------------------------------------------------------
val bootLatestThreeTestRuntimeClasspath: Configuration by configurations.creating
val bootFourTestRuntimeClasspath: Configuration by configurations.creating

dependencies {
    listOf(bootLatestThreeTestRuntimeClasspath to libs.spring.boot.dependencies.v3.latest,
            bootFourTestRuntimeClasspath to libs.spring.boot.dependencies.v4).forEach { (configuration, bom) ->
        configuration(platform(bom))
        configuration(libs.spring.boot.autoconfigure)
        configuration(libs.spring.boot.test)
        configuration(libs.spring.tx)
        configuration(libs.spring.jdbc)
        configuration(libs.spring.kafka)
        configuration(libs.slf4j.api)
        configuration(project(":tandem-inbox-spring"))
        configuration(project(":tandem-inbox-kafka"))
        configuration(project(":tandem-inbox-test"))
        configuration(platform(libs.junit.bom))
        configuration(libs.junit.jupiter)
        configuration(libs.junit.platform.launcher)
        configuration(libs.assertj.core)
    }
    // Boot 4 moved the JDBC, transaction and Kafka autoconfigurations out of spring-boot-autoconfigure.
    bootFourTestRuntimeClasspath(libs.spring.boot.jdbc)
    bootFourTestRuntimeClasspath(libs.spring.boot.transaction)
    bootFourTestRuntimeClasspath(libs.spring.boot.kafka)
}

val sourceSets = the<SourceSetContainer>()
val mainOutput = sourceSets["main"].output
val testOutput = sourceSets["test"].output

val bootLatestThreeTest = tasks.register<Test>("bootLatestThreeTest") {
    description = "Reruns the unit tests against the latest Spring Boot 3.x line."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, bootLatestThreeTestRuntimeClasspath)
    useJUnitPlatform { excludeTags("integration") }
    // The integration tests need Tandem and Testcontainers, which these classpaths do not carry.
    filter { excludeTestsMatching("*IT"); excludeTestsMatching("*IT\$*") }
    shouldRunAfter(tasks.named("test"))
}

val bootFourTest = tasks.register<Test>("bootFourTest") {
    description = "Reruns the unit tests against the Spring Boot 4.x line."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, bootFourTestRuntimeClasspath)
    useJUnitPlatform { excludeTags("integration") }
    filter { excludeTestsMatching("*IT"); excludeTestsMatching("*IT\$*") }
    shouldRunAfter(tasks.named("test"))
}

// The pause of a single partition and the rebalance listener live in Spring Kafka's container, which Boot 4
// brings in another major. Their tests need a broker and nothing of Tandem, so they can run on that classpath.
val bootFourIntegrationTest = tasks.register<Test>("bootFourIntegrationTest") {
    description = "Reruns PartitionRetryIT and RebalanceIT against the Spring Boot 4.x line (requires Docker)."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, bootFourTestRuntimeClasspath)
    useJUnitPlatform { includeTags("integration") }
    filter {
        includeTestsMatching("*PartitionRetryIT")
        includeTestsMatching("*RebalanceIT")
        excludeTestsMatching("*SpringKafkaEndToEndIT")   // needs Tandem, absent here even to load its nested classes
        excludeTestsMatching("*SpringKafkaEndToEndIT\$*")
    }
    shouldRunAfter(bootFourTest)
}

tasks.named("check") {
    dependsOn(bootLatestThreeTest, bootFourTest, bootFourIntegrationTest)
}
