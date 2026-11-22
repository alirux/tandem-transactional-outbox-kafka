plugins {
    // Lets the Java toolchain auto-provision JDK 17 when it is not already installed.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}

rootProject.name = "tandem-inbox"

// Same layout as Tandem: modules live in a directory per role, but keep flat project paths
// (`:tandem-inbox-core`, not `:libs:tandem-inbox-core`), so the project name is the artifactId.
val modulesByDirectory = mapOf(
    "libs" to listOf(
        "tandem-inbox-bom",
        "tandem-inbox-core",
        "tandem-inbox-jdbc",
        "tandem-inbox-kafka",
        "tandem-inbox-test",
        "tandem-inbox-spring",
        "tandem-inbox-spring-kafka",
        "tandem-inbox-micrometer",
        "tandem-inbox-tracing-otel",
        "tandem-inbox-admin",
    ),
    // Runnable examples: not published (docs/HLD-examples.md).
    "examples" to listOf(
        "tandem-inbox-sample",
        "tandem-inbox-sample-spring",
    ),
    // Applications shipped as an executable jar and a container image, not on Maven Central (docs/LLD-admin.md §4).
    "apps" to listOf(
        "tandem-inbox-admin-server",
    ),
    // Tools that are neither libraries nor examples: not published (docs/LLD-benchmark.md §1).
    "tools" to listOf(
        "tandem-inbox-benchmark",
    ),
)

modulesByDirectory.forEach { (directory, modules) ->
    modules.forEach { module ->
        include(module)
        project(":$module").projectDir = file("$directory/$module")
    }
}
