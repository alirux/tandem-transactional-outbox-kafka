plugins {
    alias(libs.plugins.spring.boot)
}

description = "Tandem Inbox Admin API server: the Admin API with no consumer, as an executable jar and a container " +
        "image (not on Maven Central): docs/LLD-admin.md section 4"

// Java 25, not the project-wide 17: an application constrains no consumer's classpath, so it takes the current
// LTS, as Tandem's relay image. It depends on the Java 17 artifacts of the repository unchanged.
configure<JavaPluginExtension> {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(25))
    }
}

springBoot {
    mainClass.set("com.codingful.tandem.inbox.admin.server.TandemInboxAdminServer")
    // META-INF/build-info.properties: the version the actuator's info and the startup line state. The build time is
    // left out so the jar stays reproducible.
    buildInfo {
        excludes.set(setOf("time"))
    }
}

dependencies {
    // The library of this commit: the image of a release contains the library of the same tag.
    implementation(project(":tandem-inbox-admin"))
    implementation(platform(libs.spring.boot.dependencies.admin.server))
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly(libs.postgresql)

    testImplementation(project(":tandem-inbox-test"))
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
}

// The image's build context reads the jar under a fixed name: docs/LLD-admin.md section 4, Dockerfile.
tasks.named<org.springframework.boot.gradle.tasks.bundling.BootJar>("bootJar") {
    archiveFileName.set("tandem-inbox-admin-server.jar")
}

// The integration test starts the application from the jar's classes on PostgreSQL.
tasks.named<Test>("integrationTest") {
    dependsOn(tasks.named("bootJar"))
}
