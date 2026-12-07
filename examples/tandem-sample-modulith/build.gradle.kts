plugins {
    java
    application
}

application {
    mainClass.set("com.codingful.tandem.sample.modulith.SampleModulithApplication")
}

description = "Tandem Spring Modulith sample: Tandem as the outbox behind Spring Modulith's event externalization (not published)"

configure<JavaPluginExtension> {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17))
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.add("-Xlint:all")
}

dependencies {
    // The runtime this leaf app runs on: Spring Boot 4 and the Spring Modulith line tandem-spring-modulith is
    // built against (HLD-spring-modulith §9). The BOMs align every version below.
    implementation(platform(libs.spring.boot.dependencies.v4))
    implementation(platform(libs.spring.modulith.bom))
    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")     // DataSource + transaction manager
    implementation("org.springframework.boot:spring-boot-starter-jackson")  // Jackson 3: Tandem's default payload serializer
    // Spring Modulith's events: @Externalized, @ApplicationModuleListener, and the Event Publication Registry
    // kept in this same database, so the sample shows the registry and Tandem side by side.
    implementation("org.springframework.modulith:spring-modulith-starter-jdbc")

    // The Tandem modules under demonstration: the recorder Spring Modulith externalizes through (it brings
    // tandem-spring-producer, the write side) and the relay that publishes what it wrote.
    implementation(project(":tandem-spring-modulith"))
    implementation(project(":tandem-spring-relay"))
    // The transport is a port: tandem-spring-relay wires whichever adapter is on the classpath.
    implementation(project(":tandem-kafka"))

    // [DEMO-ONLY] TandemTestContainer starts a real PostgreSQL and Kafka so the sample is self-contained, and
    // gives the runner a Kafka consumer to read back what was published. A real application supplies its
    // own DataSource and broker.
    implementation(project(":tandem-test"))

    // This module is unpublished, so the root convention configures no tests for it: the smoke test declares
    // its own JUnit 6 + AssertJ, and spring-boot-starter-test is avoided for the same reason as in
    // tandem-sample-spring (it would bring its own JUnit line).
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj.core)
    testRuntimeOnly(libs.junit.platform.launcher)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.spring.test)
}

// The smoke test boots the real sample against real containers, so it is Docker-bound and tagged
// `integration` like every other container-backed test: `./gradlew test` stays Docker-free, `check` runs it.
val sourceSets = the<SourceSetContainer>()
val testSourceSet = sourceSets["test"]

val integrationTest = tasks.register<Test>("integrationTest") {
    description = "Runs the @Tag(\"integration\") smoke test (requires Docker)."
    group = "verification"
    testClassesDirs = testSourceSet.output.classesDirs
    classpath = testSourceSet.runtimeClasspath
    useJUnitPlatform { includeTags("integration") }
    shouldRunAfter(tasks.named("test"))
}

tasks.named<Test>("test") {
    useJUnitPlatform { excludeTags("integration") }
}

tasks.named("check") {
    dependsOn(integrationTest)
}
