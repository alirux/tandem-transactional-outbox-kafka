import com.codingful.tandem.inbox.compatibility.CheckBomModules

plugins {
    `java-platform`
}

description = "Tandem Inbox BOM: aligns the versions of all Tandem Inbox modules"

dependencies {
    // Every published library module, so an application that imports this BOM can declare any of them
    // without a version. A module missing here is unusable that way: add a new published module in the
    // same change (checkBomModules fails when one is missing). The examples and the benchmark are absent.
    constraints {
        api(project(":tandem-inbox-core"))
        api(project(":tandem-inbox-jdbc"))
        api(project(":tandem-inbox-kafka"))
        api(project(":tandem-inbox-test"))
        api(project(":tandem-inbox-spring"))
        api(project(":tandem-inbox-spring-kafka"))
        api(project(":tandem-inbox-micrometer"))
        api(project(":tandem-inbox-tracing-otel"))
        api(project(":tandem-inbox-admin"))
    }
}

// The BOM must manage every published library module (the modules under libs/ but itself), and keep each
// module the baseline release's BOM manages unless its removal is a declared break (docs/LLD-release.md §3).
// The check joins `check` and checkCompatibility as it is registered.
CheckBomModules.register(
    project,
    rootProject.subprojects
        .filter { it.projectDir.parentFile.name == "libs" && it.name != project.name }
        .map { it.name }
        .toSet(),
)
