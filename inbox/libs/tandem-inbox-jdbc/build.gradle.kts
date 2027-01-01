import com.codingful.tandem.inbox.compatibility.CheckShippedChangesets
import com.codingful.tandem.inbox.compatibility.SchemaCompatTest

description = "Tandem Inbox JDBC adapter: the high-water mark store, written in the transaction of the effect"

val liquibase by configurations.creating

dependencies {
    api(project(":tandem-inbox-core"))

    testImplementation(project(":tandem-inbox-test"))
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.postgresql)
    testImplementation(libs.testcontainers.mysql)
    // GPLv2 with an exception: tests only, never a dependency of what is published (HLD-mysql section 7).
    testImplementation(libs.mysql.connector)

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

// The schema's source of truth is one Liquibase changelog per database, schema/<database>/changelog; the flat
// schema/<database>/tandem-inbox-baseline.sql is generated from it (LLD-jdbc section 7, LLD-mysql section 6).
// Liquibase lives on its own resolvable configuration so it stays a build-time tool: it is on no compile or
// runtime classpath and never reaches the published POM.
val postgresSchema = rootProject.layout.projectDirectory.dir("schema/postgres")
val mysqlSchema = rootProject.layout.projectDirectory.dir("schema/mysql")

// Applications running Liquibase or Flyway point at the changelog on the classpath rather than copying
// files out of the repository, so it ships inside the jar. The path is a published contract.
tasks.named<ProcessResources>("processResources") {
    for ((database, schemaDir) in mapOf("postgres" to postgresSchema, "mysql" to mysqlSchema)) {
        from(schemaDir.dir("changelog")) {
            into("tandem/inbox/schema/$database/changelog")
            exclude("baseline-header.sql")
        }
        from(schemaDir.file("tandem-inbox-baseline.sql")) {
            into("tandem/inbox/schema/$database")
        }
    }
}

val generateBaselineSql by tasks.registering {
    group = "schema"
    description = "Regenerates every schema/<database>/tandem-inbox-baseline.sql from its Liquibase changelog."
}

val checkBaselineSql by tasks.registering {
    group = "verification"
    description = "Fails if a schema/<database>/tandem-inbox-baseline.sql has drifted from its changelog."
}

/** How Liquibase opens a changeset: one space after the dashes on PostgreSQL, two on MySQL. */
val changesetMarker = Regex("^-- +Changeset ")

/**
 * Registers the rendering, the generation and the drift check of one database's baseline.
 *
 * @param offlineDatabase the database of Liquibase's offline URL, which renders the DDL without a live one
 */
fun registerBaseline(database: String, offlineDatabase: String, schemaDir: Directory) {
    val suffix = database.replaceFirstChar { it.uppercase() }
    val changelogDir = schemaDir.dir("changelog")
    val baselineSql = schemaDir.file("tandem-inbox-baseline.sql")
    val baselineHeader = changelogDir.file("baseline-header.sql")
    val renderedStatements = layout.buildDirectory.file("schema/$database/statements.sql")

    val render = tasks.register<JavaExec>("render${suffix}SchemaSql") {
        group = "schema"
        description = "Renders the $database changelog to SQL under the build directory."

        // Offline mode keeps its applied-changeset history in a CSV next to the changelog by default.
        // Point it at the build directory and delete it every run: this task must render the schema from
        // nothing each time, or a second run would emit only the changesets added since the first.
        val history = layout.buildDirectory.file("schema/$database/databasechangelog.csv")

        inputs.dir(changelogDir)
        outputs.file(renderedStatements)

        classpath = liquibase
        mainClass.set("liquibase.integration.commandline.LiquibaseCommandLine")
        workingDir = changelogDir.asFile
        argumentProviders.add(CommandLineArgumentProvider {
            listOf(
                "update-sql",
                "--changelog-file=db.changelog-master.xml",
                "--url=offline:$offlineDatabase?changeLogFile=${history.get().asFile.absolutePath}",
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
        val firstChangeset = lines.indexOfFirst { changesetMarker.containsMatchIn(it) }
        check(firstChangeset >= 0) { "Liquibase produced no changesets; the changelog may be empty." }
        val header = baselineHeader.asFile.readText().replace("\r\n", "\n")
        return header + "\n" + lines.drop(firstChangeset).joinToString("\n") + "\n"
    }

    val generate = tasks.register("generate${suffix}BaselineSql") {
        group = "schema"
        description = "Regenerates schema/$database/tandem-inbox-baseline.sql from the Liquibase changelog."
        dependsOn(render)
        inputs.dir(changelogDir)
        outputs.file(baselineSql)
        doLast { baselineSql.asFile.writeText(renderedBaseline()) }
    }
    generateBaselineSql.configure { dependsOn(generate) }

    // Fails the build when the committed baseline no longer matches what the changelog produces. It
    // compares against the file on disk rather than asking git, so an uncommitted edit is not drift.
    val check = tasks.register("check${suffix}BaselineSql") {
        group = "verification"
        description = "Fails if schema/$database/tandem-inbox-baseline.sql has drifted from the changelog."
        dependsOn(render)
        inputs.dir(changelogDir)
        inputs.file(baselineSql)
        mustRunAfter(generate)
        doLast {
            if (baselineSql.asFile.readText().replace("\r\n", "\n") != renderedBaseline()) {
                throw GradleException(
                    "schema/$database/tandem-inbox-baseline.sql is out of date with the changelog under " +
                        "schema/$database/changelog. Run ./gradlew generateBaselineSql and commit the result.",
                )
            }
        }
    }
    checkBaselineSql.configure { dependsOn(check) }
}

registerBaseline("postgres", "postgresql", postgresSchema)
registerBaseline("mysql", "mysql", mysqlSchema)

// A baseline generated in the same run is the one the resources carry.
tasks.withType<ProcessResources>().configureEach {
    mustRunAfter("generatePostgresBaselineSql", "generateMysqlBaselineSql")
}

tasks.named("check") { dependsOn(checkBaselineSql) }

// Every changeset the baseline release shipped is still there, unchanged (docs/LLD-release.md §3). The
// changelogs are the directories the jar packages under tandem/inbox/schema/<database>/changelog.
CheckShippedChangesets.register(project, "postgres", postgresSchema.dir("changelog"))
CheckShippedChangesets.register(project, "mysql", mysqlSchema.dir("changelog"))

// The baseline release's adapter on a database it populated, upgraded with the current changelog
// (docs/LLD-release.md §3.1). PostgreSQL only: 0.1.0, the first baseline, ships no MySQL schema.
SchemaCompatTest.register(project, "postgres")

// The scenario's libraries. The module comes at the baseline release from Maven Central, added by the
// registration above; no project of this build is on the scenario's classpath.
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
