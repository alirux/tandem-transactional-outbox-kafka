import com.codingful.tandem.inbox.compatibility.CheckShippedChangesets

description = "Tandem Inbox JDBC adapter: the high-water mark store, written in the transaction of the effect"

val liquibase by configurations.creating

dependencies {
    api(project(":tandem-inbox-core"))

    testImplementation(project(":tandem-inbox-test"))
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.postgresql)

    liquibase(libs.liquibase.core)
    liquibase(libs.picocli) { version { require("4.7.7") } }
    // liquibase-core still resolves commons-lang3 3.17.0, which carries a moderate ReDoS advisory
    // fixed in 3.18.0. Build-time only: this configuration never reaches a compile or runtime
    // classpath, let alone the published POM.
    constraints {
        liquibase(libs.commons.lang3) {
            because("CVE remediation: commons-lang3 below 3.18.0 carries a moderate ReDoS advisory")
        }
    }
}

// The schema's source of truth is the Liquibase changelog under schema/postgres/changelog; the flat
// schema/postgres/tandem-inbox-baseline.sql is generated from it (LLD-jdbc section 7). Liquibase lives
// on its own resolvable configuration so it stays a build-time tool: it is on no compile or runtime
// classpath and never reaches the published POM.
val schemaDir = rootProject.layout.projectDirectory.dir("schema/postgres")

// Applications running Liquibase or Flyway point at the changelog on the classpath rather than copying
// files out of the repository, so it ships inside the jar. The path is a published contract.
tasks.named<ProcessResources>("processResources") {
    from(schemaDir.dir("changelog")) {
        into("tandem/inbox/schema/postgres/changelog")
        exclude("baseline-header.sql")
    }
    from(schemaDir.file("tandem-inbox-baseline.sql")) {
        into("tandem/inbox/schema/postgres")
    }
}

val changelogDir = schemaDir.dir("changelog")
val baselineSql = schemaDir.file("tandem-inbox-baseline.sql")
val baselineHeader = changelogDir.file("baseline-header.sql")
val renderedStatements = layout.buildDirectory.file("schema/statements.sql")

val renderSchemaSql by tasks.registering(JavaExec::class) {
    group = "schema"
    description = "Renders the changelog to SQL under the build directory."

    // Offline mode keeps its applied-changeset history in a CSV next to the changelog by default.
    // Point it at the build directory and delete it every run: this task must render the schema from
    // nothing each time, or a second run would emit only the changesets added since the first.
    val history = layout.buildDirectory.file("schema/databasechangelog.csv")

    inputs.dir(changelogDir)
    outputs.file(renderedStatements)

    classpath = liquibase
    mainClass.set("liquibase.integration.commandline.LiquibaseCommandLine")
    workingDir = changelogDir.asFile
    // An offline URL renders the DDL without a live database.
    argumentProviders.add(CommandLineArgumentProvider {
        listOf(
            "update-sql",
            "--changelog-file=db.changelog-master.xml",
            "--url=offline:postgresql?changeLogFile=${history.get().asFile.absolutePath}",
            "--output-file=${renderedStatements.get().asFile.absolutePath}",
        )
    })

    doFirst {
        renderedStatements.get().asFile.parentFile.mkdirs()
        history.get().asFile.delete()
    }
}

// Liquibase opens its output with a banner carrying a wall-clock "Ran at" stamp; keeping only from the
// first changeset marker on makes the baseline a pure function of the changelog. Always LF.
fun renderedBaseline(): String {
    val lines = renderedStatements.get().asFile.readLines()
    val firstChangeset = lines.indexOfFirst { it.startsWith("-- Changeset ") }
    check(firstChangeset >= 0) { "Liquibase produced no changesets; the changelog may be empty." }
    val header = baselineHeader.asFile.readText().replace("\r\n", "\n")
    return header + "\n" + lines.drop(firstChangeset).joinToString("\n") + "\n"
}

val generateBaselineSql by tasks.registering {
    group = "schema"
    description = "Regenerates schema/postgres/tandem-inbox-baseline.sql from the Liquibase changelog."
    dependsOn(renderSchemaSql)
    inputs.dir(changelogDir)
    outputs.file(baselineSql)
    doLast { baselineSql.asFile.writeText(renderedBaseline()) }
}

// Fails the build when the committed baseline no longer matches what the changelog produces. It
// compares against the file on disk rather than asking git, so an uncommitted edit is not drift.
val checkBaselineSql by tasks.registering {
    group = "verification"
    description = "Fails if schema/postgres/tandem-inbox-baseline.sql has drifted from the changelog."
    dependsOn(renderSchemaSql)
    inputs.dir(changelogDir)
    inputs.file(baselineSql)
    mustRunAfter(generateBaselineSql)
    doLast {
        if (baselineSql.asFile.readText().replace("\r\n", "\n") != renderedBaseline()) {
            throw GradleException(
                "schema/postgres/tandem-inbox-baseline.sql is out of date with the changelog under " +
                    "schema/postgres/changelog. Run ./gradlew generateBaselineSql and commit the result.",
            )
        }
    }
}

tasks.named("check") { dependsOn(checkBaselineSql) }

// Every changeset the baseline release shipped is still there, unchanged (docs/LLD-release.md §3). The
// changelog is the directory the jar packages under tandem/inbox/schema/postgres/changelog.
CheckShippedChangesets.register(project, changelogDir)
