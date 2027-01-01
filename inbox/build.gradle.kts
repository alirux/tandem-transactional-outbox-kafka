import com.codingful.tandem.inbox.compatibility.CheckInterfaceKinds
import com.codingful.tandem.inbox.compatibility.CheckJavaApi
import com.codingful.tandem.inbox.compatibility.CheckSpringMetadata
import com.codingful.tandem.inbox.compatibility.CompatibilityBaseline

plugins {
    // The root project's own `check` runs the build checks that belong to no module (the skill's references).
    base
    // Applied per published module below; declared here so it is on the build classpath once (docs/LLD-release.md §2).
    alias(libs.plugins.vanniktech.maven.publish) apply false
}

allprojects {
    group = "com.codingful"
    // A release injects its version through the VERSION env var; locally the build is a SNAPSHOT.
    version = System.getenv("VERSION") ?: "0.1.0-SNAPSHOT"
}

// The generated `libs` accessor only resolves in the root script scope, so capture the test
// dependencies here and reference them inside the subprojects block below.
val junitBom = libs.junit.bom
val junitJupiter = libs.junit.jupiter
val assertjCore = libs.assertj.core
val junitLauncher = libs.junit.platform.launcher

// Modules that are applications, not libraries: not published, out of the BOM. They keep the Java
// toolchain, the test/integrationTest split and `check`, but build no sources or javadoc jar and
// run no javadoc (as Tandem's `unpublishedModules`, docs/HLD-examples.md section 1).
val unpublishedModules = setOf("tandem-inbox-sample", "tandem-inbox-sample-spring", "tandem-inbox-benchmark",
        "tandem-inbox-admin-server")

// The BOM carries no code: no java-library, no toolchain, no tests (libs/tandem-inbox-bom).
val bomModule = "tandem-inbox-bom"

// The published library modules: everything under libs/ but the BOM. These are the modules the BOM
// constrains and the compatibility gates check (docs/LLD-release.md §2, §3).
val libraryModules = subprojects.filter { it.projectDir.parentFile.name == "libs" }.map { it.name }.toSet() - bomModule

// The library modules whose jar carries Spring configuration metadata: each runs checkSpringMetadata.
val springMetadataModules = setOf("tandem-inbox-spring", "tandem-inbox-admin")

// The root task that runs every gate; each gate adds itself to it as it is registered
// (CompatibilityBaseline.registerGate), so this task keeps no list of them.
tasks.register(CompatibilityBaseline.CHECK_COMPATIBILITY) {
    group = "verification"
    description = "Runs every compatibility gate (the ones that compare with the baseline skip when it is empty)."
}

// Test-only properties, for the CI jobs of docs/LLD-release.md §4. Read once here and applied to every Test task.
val testJava = providers.gradleProperty("tandem.inbox.test.java")
val testKafka = providers.gradleProperty("tandem.inbox.test.kafka")
val updateReference = providers.gradleProperty("tandem.inbox.updateReference")

subprojects {
    val published = name !in unpublishedModules
    val isBom = name == bomModule

    if (published) {
        // Maven Central through the Central Portal; the publishing plugin also builds the sources and
        // javadoc jars, so the java plugin's own withSourcesJar/withJavadocJar are not used.
        apply(plugin = "com.vanniktech.maven.publish")
        configure<com.vanniktech.maven.publish.MavenPublishBaseExtension> {
            publishToMavenCentral()
            signAllPublications()
            pom {
                name.set(project.name)
                description.set(project.description ?: project.name)
                url.set("https://github.com/alirux/tandem-transactional-outbox-kafka")
                licenses {
                    license {
                        name.set("The Apache License, Version 2.0")
                        url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                    }
                }
                developers {
                    developer {
                        id.set("codingful")
                        name.set("Codingful")
                    }
                }
                scm {
                    url.set("https://github.com/alirux/tandem-transactional-outbox-kafka")
                    connection.set("scm:git:https://github.com/alirux/tandem-transactional-outbox-kafka.git")
                    developerConnection.set("scm:git:ssh://git@github.com/alirux/tandem-transactional-outbox-kafka.git")
                }
            }
        }
        // `check` builds the javadoc jar the release publishes, so a javadoc error fails the pull request
        // and not the tag. Matched by name because the publishing plugin registers the task later, and
        // the BOM has none.
        tasks.matching { it.name == "check" }.configureEach {
            dependsOn(tasks.matching { it.name == "plainJavadocJar" })
        }
    }

    if (isBom) {
        return@subprojects
    }

    // Every other module is a Java library on a Java 17 toolchain with JUnit + AssertJ, like Tandem.
    apply(plugin = "java-library")

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(17))
        }
    }

    // The baseline configurations and the gates of docs/LLD-release.md §3 that every library module runs.
    if (name in libraryModules) {
        CompatibilityBaseline.registerLibrary(project)
        val interfaceKinds = CheckInterfaceKinds.register(project)
        CheckJavaApi.register(project, libraryModules, interfaceKinds)
        if (name in springMetadataModules) {
            CheckSpringMetadata.register(project, springMetadataModules)
            // The configuration processor writes a property's description only when it compiles the class
            // declaring it, so an incremental compilation leaves the others without one. A full compilation
            // keeps the metadata of the jar complete. The flag is not part of the build cache key, so the
            // input keys these compilations apart from any an incremental compilation stored.
            tasks.named<JavaCompile>("compileJava") {
                options.isIncremental = false
                inputs.property("fullCompilation", true)
            }
        }
    }

    tasks.withType<JavaCompile>().configureEach {
        options.compilerArgs.add("-Xlint:all")
    }

    // A stable module name for the module path, named after the module's root package
    // (tandem-inbox-jdbc: com.codingful.tandem.inbox.jdbc), as Tandem does.
    tasks.named<Jar>("jar") {
        manifest {
            attributes("Automatic-Module-Name" to "com.codingful." + project.name.replace('-', '.'))
        }
    }

    dependencies {
        "testImplementation"(platform(junitBom))
        "testImplementation"(junitJupiter)
        "testImplementation"(assertjCore)
        "testRuntimeOnly"(junitLauncher)
    }

    // `test` runs the Docker-free unit tests; `integrationTest` runs the @Tag("integration")
    // Testcontainers tests, as in Tandem. `check` runs both; skip the integration tests locally with
    // `./gradlew check -x integrationTest`.
    tasks.named<Test>("test") {
        useJUnitPlatform { excludeTags("integration") }
    }

    val testSourceSet = the<SourceSetContainer>()["test"]
    val integrationTest = tasks.register<Test>("integrationTest") {
        description = "Runs @Tag(\"integration\") tests (require Docker)."
        group = "verification"
        testClassesDirs = testSourceSet.output.classesDirs
        classpath = testSourceSet.runtimeClasspath
        // The suites that start a MySQL: -Ptandem.inbox.test.mysql=false leaves them out, =only runs nothing else.
        // The postgres and mysql jobs of CI vary one database each, and the rest would repeat what `build` ran.
        val mysql = providers.gradleProperty("tandem.inbox.test.mysql").getOrElse("true")
        require(mysql in setOf("true", "false", "only")) { "tandem.inbox.test.mysql is true, false or only, not $mysql" }
        useJUnitPlatform {
            includeTags(if (mysql == "only") "integration & mysql" else "integration")
            if (mysql == "false") {
                excludeTags("mysql")
            }
        }
        shouldRunAfter(tasks.named("test"))
    }
    // Another PostgreSQL major, for every test task: -Ptandem.inbox.test.postgres.image=postgres:18-alpine
    tasks.withType<Test>().configureEach {
        val postgresImage = providers.gradleProperty("tandem.inbox.test.postgres.image")
        inputs.property("postgresImage", postgresImage.orElse("default"))
        postgresImage.orNull?.let { systemProperty("tandem.inbox.test.postgres.image", it) }
        // Another MySQL image: -Ptandem.inbox.test.mysql.image=mysql:9.7
        val mysqlImage = providers.gradleProperty("tandem.inbox.test.mysql.image")
        inputs.property("mysqlImage", mysqlImage.orElse("default"))
        mysqlImage.orNull?.let { systemProperty("tandem.inbox.test.mysql.image", it) }
    }
    // Another JDK for every test task: -Ptandem.inbox.test.java=25 (the java-latest job of CI).
    tasks.withType<Test>().configureEach {
        inputs.property("testJava", testJava.orElse("default"))
        testJava.orNull?.let { version ->
            javaLauncher.set(project.the<JavaToolchainService>().launcherFor {
                languageVersion.set(JavaLanguageVersion.of(version.toInt()))
            })
        }
    }
    // Another Kafka client for the test runtime classpaths: -Ptandem.inbox.test.kafka=4.2.2 (the
    // kafka-latest job of CI). Matched by name so the extra classpaths of a module (bootFour...) are covered.
    configurations.matching { it.name.endsWith("estRuntimeClasspath") }.configureEach {
        testKafka.orNull?.let { version ->
            resolutionStrategy.eachDependency {
                if (requested.group == "org.apache.kafka" && requested.name == "kafka-clients") {
                    useVersion(version)
                }
            }
        }
    }
    tasks.withType<Test>().configureEach {
        inputs.property("testKafka", testKafka.orElse("default"))
        testKafka.orNull?.let { systemProperty("tandem.inbox.test.kafka", it) }
    }
    // The reference files (meters.txt, spans.txt, guide/configuration.md): -Ptandem.inbox.updateReference=true
    // makes their tests rewrite them instead of comparing. In write mode the task's state is not tracked, so
    // it always runs and rewrites what differs.
    tasks.withType<Test>().configureEach {
        inputs.property("updateReference", updateReference.orElse("false"))
        updateReference.orNull?.let { systemProperty("tandem.inbox.updateReference", it) }
        if (updateReference.orNull?.let { it.toBoolean() } == true) {
            doNotTrackState("-Ptandem.inbox.updateReference=true rewrites the reference files in the source tree")
        }
    }
    tasks.named("check") {
        dependsOn(integrationTest)
        if (published) {
            dependsOn(tasks.named("javadoc"))
        }
    }
}

// The references of the adoption skill, generated from the guide (docs/LLD-release.md §6).
apply(from = "gradle/skill-references.gradle.kts")

// The aggregated coverage report CI uploads to Codecov (docs/LLD-release.md §4).
apply(from = "gradle/coverage.gradle.kts")
