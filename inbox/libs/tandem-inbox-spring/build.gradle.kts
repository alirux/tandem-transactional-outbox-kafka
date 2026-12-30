description = "Tandem Inbox Spring integration: the join with Spring's transaction, @TransactionalInbox and the autoconfiguration"

dependencies {
    api(project(":tandem-inbox-core"))
    api(project(":tandem-inbox-jdbc"))

    // Spring is compile-only so that no Spring version reaches the published POM: the application brings
    // its own Boot 3.x or 4.x and the JVM binds at runtime (docs/LLD-spring.md section 1). The BOM only
    // aligns the compile-time versions; it is not published.
    compileOnly(platform(libs.spring.boot.dependencies))
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.spring.tx)
    compileOnly(libs.spring.jdbc)
    // Spring Boot always ships SLF4J; declaring it compile-only adds nothing to the footprint.
    compileOnly(libs.slf4j.api)
    // Optional, like Spring itself (docs/LLD-observability.md section 6): the Micrometer metrics when the
    // application adds tandem-inbox-micrometer, the outcome on Spring Kafka's observation when it observes.
    compileOnly(project(":tandem-inbox-micrometer"))
    compileOnly(libs.micrometer.core)
    compileOnly(libs.micrometer.observation)

    // Generates META-INF/spring-configuration-metadata.json for IDE completion and the reference page.
    annotationProcessor(platform(libs.spring.boot.dependencies))
    annotationProcessor(libs.spring.boot.configuration.processor)

    testImplementation(platform(libs.spring.boot.dependencies))
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.spring.tx)
    testImplementation(libs.spring.jdbc)
    testImplementation(libs.slf4j.api)
    testImplementation(project(":tandem-inbox-test"))
    testImplementation(project(":tandem-inbox-micrometer"))
    testImplementation(libs.micrometer.core)
    testImplementation(libs.micrometer.observation)
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    // To read the log lines; quiet by logback-test.xml.
    testImplementation(libs.logback.classic)
    testRuntimeOnly(libs.postgresql)
    // GPLv2 with an exception: tests only (HLD-mysql section 7).
    testRuntimeOnly(libs.mysql.connector)
}

// The configuration processor reads META-INF/additional-spring-configuration-metadata.json off the
// processed resources, so they must be there before compileJava runs; otherwise it is silently ignored.
tasks.named("compileJava") {
    inputs.files(tasks.named("processResources"))
}

// `-Ptandem.inbox.updateReference=true` makes ConfigurationReferenceTest rewrite guide/configuration.md;
// the root build forwards the property to every Test task. The page is an input, so that a change to it alone
// reruns the test that compares it, here and in tandem-inbox-admin.
tasks.withType<Test>().configureEach {
    inputs.file(rootProject.file("guide/configuration.md")).withPathSensitivity(PathSensitivity.RELATIVE)
}

// ---------------------------------------------------------------------------------------------------
// Three-line compatibility matrix (docs/LLD-spring.md section 1)
//
// The main sources are compiled once against the Boot 3.3 baseline. These tasks rerun the same compiled
// unit tests and main classes with Spring swapped on the runtime classpath: the latest 3.x and the 4.x
// line. The integration tests stay on the baseline. On Boot 4 the JDBC and transaction autoconfigurations
// moved out of spring-boot-autoconfigure, so that classpath adds their modules.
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
        configuration(libs.slf4j.api)
        configuration("ch.qos.logback:logback-classic")
        configuration(project(":tandem-inbox-core"))
        configuration(project(":tandem-inbox-jdbc"))
        configuration(project(":tandem-inbox-test"))
        configuration(project(":tandem-inbox-micrometer"))
        configuration("io.micrometer:micrometer-core")
        configuration("io.micrometer:micrometer-observation")
        configuration(platform(libs.junit.bom))
        configuration(libs.junit.jupiter)
        configuration(libs.junit.platform.launcher)
        configuration(libs.assertj.core)
    }
    bootFourTestRuntimeClasspath(libs.spring.boot.jdbc)
    bootFourTestRuntimeClasspath(libs.spring.boot.transaction)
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
    shouldRunAfter(tasks.named("test"))
}

val bootFourTest = tasks.register<Test>("bootFourTest") {
    description = "Reruns the unit tests against the Spring Boot 4.x line."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, bootFourTestRuntimeClasspath)
    useJUnitPlatform { excludeTags("integration") }
    shouldRunAfter(tasks.named("test"))
}

tasks.named("check") {
    dependsOn(bootLatestThreeTest, bootFourTest)
}
