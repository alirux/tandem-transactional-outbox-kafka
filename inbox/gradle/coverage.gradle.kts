// The coverage of the inbox's libraries (docs/LLD-release.md §4): one JaCoCo report that maps the execution
// data of every module and every test phase against the sources of all of them, so a line of one module run by
// a test of another counts. It is the only Java report CI uploads to Codecov. Applied at the end of the root
// build.gradle.kts, after every module has its java-library plugin.

apply(plugin = "jacoco")

val coveredModules = subprojects.filter { it.projectDir.parentFile.name == "libs" && it.name != "tandem-inbox-bom" }

coveredModules.forEach { it.apply(plugin = "jacoco") }

tasks.register<JacocoReport>("aggregatedCoverageReport") {
    description = "Aggregated JaCoCo coverage of the library modules, every test phase included."
    group = "verification"

    coveredModules.forEach { covered ->
        val main = covered.the<SourceSetContainer>()["main"]
        sourceDirectories.from(main.allSource.sourceDirectories)
        classDirectories.from(main.output.classesDirs)
        // Every Test task, so a phase a module adds later is run and read with no change here. The fileTree
        // tolerates a skipped phase (`-x integrationTest`).
        dependsOn(covered.tasks.withType<Test>())
        executionData.from(covered.fileTree(covered.layout.buildDirectory.dir("jacoco")) { include("*.exec") })
    }

    reports {
        xml.required.set(true)
        html.required.set(true)
        xml.outputLocation.set(layout.buildDirectory.file("reports/jacoco/aggregated/aggregated.xml"))
        html.outputLocation.set(layout.buildDirectory.dir("reports/jacoco/aggregated/html"))
    }
}
