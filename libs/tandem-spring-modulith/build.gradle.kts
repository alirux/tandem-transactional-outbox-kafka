description = "Tandem Spring Modulith integration: the outbox behind Spring Modulith's event externalization (Boot 4 only)"

dependencies {
    // The write side this module records through: the events tier's listener, its transaction checks and the
    // repository behind it (HLD-spring-modulith §5). Re-exports tandem-jdbc and tandem-core.
    api(project(":tandem-spring-producer"))

    // Spring and Spring Modulith are compile-only: the application that wants this module already has both,
    // and binds its own versions at runtime. Unlike the two Spring modules serving 3.x and 4.x with one jar,
    // this one exists on Boot 4 only, because Spring Modulith 2.1 does (HLD-spring-modulith §9), so it
    // compiles against the lowest Modulith line it supports and the Boot line that one requires.
    compileOnly(platform(libs.spring.boot.dependencies.v4))
    compileOnly(platform(libs.spring.modulith.bom))
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.spring.modulith.events.api)
    compileOnly(libs.spring.modulith.events.core)
    compileOnly(libs.slf4j.api)

    // Generates META-INF/spring-configuration-metadata.json for IDE completion (LLD-spring-config §2.4).
    annotationProcessor(platform(libs.spring.boot.dependencies.v4))
    annotationProcessor(libs.spring.boot.configuration.processor)

    // Tests run against a real Spring context and a real Modulith externalization configuration, with
    // InMemoryOutbox as the outbox (no mocks, no database); the integration test adds a real PostgreSQL and
    // Kafka, and the autoconfigured relay that publishes what the recorder wrote.
    testImplementation(platform(libs.spring.boot.dependencies.v4))
    testImplementation(platform(libs.spring.modulith.bom))
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.spring.tx)
    testImplementation(libs.spring.jdbc)
    testImplementation(libs.spring.modulith.events.api)
    testImplementation(libs.spring.modulith.events.core)
    testImplementation(libs.slf4j.api)
    // A binding whose appenders a test can read, for the warning this module logs; also the one Spring Boot
    // itself brings.
    testImplementation(libs.logback.classic)
    // A Spring Message as the result of Modulith's mapping, which the recorder refuses (HLD-spring-modulith §5.3).
    testImplementation("org.springframework:spring-messaging")
    // Reads the generated configuration metadata (ConfigurationMetadataTest), with the Jackson a Boot 4 line carries.
    testImplementation(libs.jackson3.databind)
    testImplementation(project(":tandem-test"))
    testImplementation(testFixtures(project(":tandem-test")))
    testImplementation(project(":tandem-spring-relay"))
    testImplementation(project(":tandem-kafka"))
}

// The configuration processor reads META-INF/additional-spring-configuration-metadata.json off the
// *processed* resources, so they must be there before compileJava runs (as in tandem-spring-producer).
tasks.named("compileJava") {
    inputs.files(tasks.named("processResources"))
}

// ---------------------------------------------------------------------------------------------------
// The latest Spring Modulith line (HLD-spring-modulith §9).
//
// The parts of Modulith the recorder uses are public API, but Modulith makes no compatibility promise
// about them, and the recorder detects another outbox provider by the names of internal classes. So the
// compiled unit tests run a second time with the latest Modulith, and the Boot line it requires, swapped
// onto the runtime classpath. The Docker-bound integration test stays on the lowest line.
// ---------------------------------------------------------------------------------------------------
val modulithLatestTestRuntimeClasspath: Configuration by configurations.creating

dependencies {
    modulithLatestTestRuntimeClasspath(platform(libs.spring.boot.dependencies.modulith.latest))
    modulithLatestTestRuntimeClasspath(platform(libs.spring.modulith.bom.latest))
    modulithLatestTestRuntimeClasspath(project(":tandem-spring-producer"))
    modulithLatestTestRuntimeClasspath(libs.spring.boot.autoconfigure)
    modulithLatestTestRuntimeClasspath(libs.spring.boot.test)
    modulithLatestTestRuntimeClasspath(libs.spring.tx)
    modulithLatestTestRuntimeClasspath(libs.spring.jdbc)
    modulithLatestTestRuntimeClasspath(libs.spring.modulith.events.api)
    modulithLatestTestRuntimeClasspath(libs.spring.modulith.events.core)
    modulithLatestTestRuntimeClasspath(libs.slf4j.api)
    modulithLatestTestRuntimeClasspath(libs.logback.classic)
    modulithLatestTestRuntimeClasspath("org.springframework:spring-messaging")
    modulithLatestTestRuntimeClasspath(libs.jackson3.databind)
    modulithLatestTestRuntimeClasspath(project(":tandem-test"))
    modulithLatestTestRuntimeClasspath(testFixtures(project(":tandem-test")))
    modulithLatestTestRuntimeClasspath(project(":tandem-spring-relay"))
    modulithLatestTestRuntimeClasspath(project(":tandem-kafka"))
    modulithLatestTestRuntimeClasspath(platform(libs.junit.bom))
    modulithLatestTestRuntimeClasspath(libs.junit.jupiter)
    modulithLatestTestRuntimeClasspath(libs.junit.platform.launcher)
    modulithLatestTestRuntimeClasspath(libs.assertj.core)
}

val sourceSets = the<SourceSetContainer>()
val mainOutput = sourceSets["main"].output
val testOutput = sourceSets["test"].output

val modulithLatestTest = tasks.register<Test>("modulithLatestTest") {
    description = "Re-runs the unit tests against the latest Spring Modulith line."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, modulithLatestTestRuntimeClasspath)
    useJUnitPlatform { excludeTags("integration") }
    shouldRunAfter(tasks.named("test"))
}

tasks.named("check") {
    dependsOn(modulithLatestTest)
}
