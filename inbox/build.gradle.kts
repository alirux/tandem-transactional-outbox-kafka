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
val unpublishedModules = setOf("tandem-inbox-sample", "tandem-inbox-sample-spring")

subprojects {
    val published = name !in unpublishedModules

    // Every module is a Java library on a Java 17 toolchain with JUnit + AssertJ, like Tandem.
    apply(plugin = "java-library")

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(17))
        }
        // Sources and javadoc jars, required by Maven Central; `check` also runs javadoc.
        if (published) {
            withSourcesJar()
            withJavadocJar()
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
        useJUnitPlatform { includeTags("integration") }
        shouldRunAfter(tasks.named("test"))
    }
    // Another PostgreSQL major, for every test task: -Ptandem.inbox.test.postgres.image=postgres:18-alpine
    tasks.withType<Test>().configureEach {
        val postgresImage = providers.gradleProperty("tandem.inbox.test.postgres.image")
        inputs.property("postgresImage", postgresImage.orElse("default"))
        postgresImage.orNull?.let { systemProperty("tandem.inbox.test.postgres.image", it) }
    }
    tasks.named("check") {
        dependsOn(integrationTest)
        if (published) {
            dependsOn(tasks.named("javadoc"))
        }
    }
}
