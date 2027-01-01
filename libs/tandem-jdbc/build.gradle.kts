import com.codingful.tandem.compatibility.CheckShippedChangesets
import com.codingful.tandem.compatibility.SchemaCompatTest

description = "Tandem JDBC adapter — write-side insert and the relay engine (PostgreSQL baseline)"

val liquibase by configurations.creating

dependencies {
    api(project(":tandem-core"))
    // Adapter uses only java.sql (JDK). No Kafka, no metrics library, no JSON binding (minimal footprint).

    // PgNotifyWakeup is the one class needing the driver's LISTEN/NOTIFY API (dispatch-latency §3.4).
    // compileOnly: it is never redistributed, so the client write-side footprint is unchanged, and the
    // class is loaded only where a relay opts into `Wakeup.PG_NOTIFY` — where a Postgres application
    // has the driver anyway.
    compileOnly(libs.postgresql)

    // Unit tests: the in-memory collaborators (no DB).
    testImplementation(project(":tandem-test"))
    // The reference-file helper (LLD-api-stability §8.1), internal-only and not published (see
    // libs/tandem-test/build.gradle.kts).
    testImplementation(testFixtures(project(":tandem-test")))

    // Integration tests: a real PostgreSQL via Testcontainers + the JDBC driver at runtime.
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.postgresql)
    // A connection pool, so the wakeup's connection is exercised the way applications provide it.
    testImplementation(libs.hikaricp)

    liquibase(libs.liquibase.core)
    liquibase(libs.picocli) { version { require("4.7.7") } }
    // liquibase-core still resolves commons-lang3 3.17.0, which carries a moderate ReDoS advisory
    // fixed in 3.18.0. Build-time only: this configuration never reaches a compile or runtime
    // classpath, let alone the published POM, but it is part of the dependency graph CI submits.
    constraints {
        liquibase(libs.commons.lang3) {
            because("CVE remediation: commons-lang3 below 3.18.0 carries a moderate ReDoS advisory")
        }
    }
}

// The schema's source of truth is the Liquibase changelog under schema/postgres/changelog; the flat
// schema/postgres/tandem-baseline.sql an operator applies to an empty database is generated from it
// (LLD-jdbc §6). Liquibase lives on its own resolvable configuration so it stays a build-time tool:
// it is not on any compile or runtime classpath and never reaches the published POM.
val schemaDir = rootProject.layout.projectDirectory.dir("schema/postgres")

// Adopters running Liquibase themselves point at the changelog on the classpath rather than copying
// files out of the repository, so it ships inside the jar. Resources carry no dependency weight, so
// this does not widen the client footprint. The path is a published contract — renaming it breaks
// every `spring.liquibase.change-log` that references it.
tasks.named<ProcessResources>("processResources") {
    from(schemaDir.dir("changelog")) {
        into("tandem/schema/postgres/changelog")
        exclude("baseline-header.sql")
    }
}

val changelogDir = schemaDir.dir("changelog")
val baselineSql = schemaDir.file("tandem-baseline.sql")
// Liquibase renders the statements only; the contract preamble an operator reads is prepended from a
// file rather than inlined here, so the build script holds no prose.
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
    // Liquibase resolves an unqualified changelog name against its search path, which defaults to
    // the working directory.
    workingDir = changelogDir.asFile
    // An offline URL renders the DDL without a live database, so generating the schema needs no
    // container and no credentials.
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

// Liquibase opens its output with a banner carrying a wall-clock "Ran at" stamp, which would change
// the file on every run and leave the drift gate permanently red. Keeping only from the first
// changeset marker on makes the baseline a pure function of the changelog. The baseline is always LF,
// whatever line endings the working copy was checked out with.
fun renderedBaseline(): String {
    val lines = renderedStatements.get().asFile.readLines()
    val firstChangeset = lines.indexOfFirst { it.startsWith("-- Changeset ") }
    check(firstChangeset >= 0) { "Liquibase produced no changesets; the changelog may be empty." }
    val header = baselineHeader.asFile.readText().replace("\r\n", "\n")
    return header + "\n" + lines.drop(firstChangeset).joinToString("\n") + "\n"
}

val generateBaselineSql by tasks.registering {
    group = "schema"
    description = "Regenerates schema/postgres/tandem-baseline.sql from the Liquibase changelog."
    dependsOn(renderSchemaSql)
    inputs.dir(changelogDir)
    outputs.file(baselineSql)
    doLast { baselineSql.asFile.writeText(renderedBaseline()) }
}

// Fails the build when the committed baseline no longer matches what the changelog produces — the
// same regenerate-and-diff gate tandem-cli applies to its generated Admin API client. It compares
// against the file on disk rather than asking git, so an uncommitted edit is not mistaken for drift.
val checkBaselineSql by tasks.registering {
    group = "verification"
    description = "Fails if schema/postgres/tandem-baseline.sql has drifted from the changelog."
    dependsOn(renderSchemaSql)
    inputs.dir(changelogDir)
    inputs.file(baselineSql)
    doLast {
        if (baselineSql.asFile.readText().replace("\r\n", "\n") != renderedBaseline()) {
            throw GradleException(
                "schema/postgres/tandem-baseline.sql is out of date with the changelog under " +
                    "schema/postgres/changelog. Run ./gradlew generateBaselineSql and commit the result.",
            )
        }
    }
}

tasks.named("check") { dependsOn(checkBaselineSql) }

// The schema's compatibility gates (LLD-api-stability §5): checkShippedChangesets compares the changesets the
// baseline release shipped with the working tree's, and schemaCompatTest runs the baseline release's adapter
// on a database it populated, once the current changelog has upgraded it. Each joins `check` and
// checkCompatibility as it is registered.
CheckShippedChangesets.register(project, changelogDir)
SchemaCompatTest.register(project)

// The write-side vectors (LLD-write-side-vectors §5) are read from the repository root, outside the module's
// own sources: undeclared, a file edited by hand would leave a test task up to date.
tasks.withType<Test>().configureEach {
    inputs.files(rootProject.layout.projectDirectory.dir("schema/write-side"))
        .withPropertyName("writeSideVectors")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}

// The scenario's libraries. tandem-jdbc, with its tandem-core, comes at the baseline release from Maven
// Central, added by the registration above; no project of this build is on the scenario's classpath.
dependencies {
    "schemaCompatTestImplementation"(platform(libs.testcontainers.bom))
    "schemaCompatTestImplementation"(libs.testcontainers.postgresql)
    "schemaCompatTestImplementation"(libs.postgresql)
    "schemaCompatTestImplementation"(libs.liquibase.core)
    "schemaCompatTestImplementation"(platform(libs.junit.bom))
    "schemaCompatTestImplementation"(libs.junit.jupiter)
    "schemaCompatTestImplementation"(libs.assertj.core)
    "schemaCompatTestRuntimeOnly"(libs.junit.platform.launcher)
}
