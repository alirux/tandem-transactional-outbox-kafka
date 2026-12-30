import com.codingful.tandem.inbox.compatibility.CheckOpenApi

description = "Tandem Inbox Admin API: the REST operations on the marks, on Spring MVC, off by default"

dependencies {
    // The InboxAdmin bean and its store come from the Spring integration.
    api(project(":tandem-inbox-spring"))

    // Spring is compile-only so that no Spring version reaches the published POM: the application brings its
    // own Boot 3.x or 4.x and its spring-boot-starter-web (docs/LLD-admin.md section 2.1). spring-web carries
    // the REST annotations, spring-webmvc the resolver of the errors raised before a controller is chosen.
    compileOnly(platform(libs.spring.boot.dependencies))
    compileOnly(libs.spring.boot.autoconfigure)
    compileOnly(libs.spring.web)
    compileOnly(libs.spring.webmvc)
    compileOnly(libs.spring.tx)
    compileOnly(libs.slf4j.api)
    compileOnly(libs.jakarta.servlet.api)
    // Annotations only, never a databind type: Boot 3 carries Jackson 2, Boot 4 Jackson 3, and this is the
    // one artifact both generations share.
    compileOnly(libs.jackson.annotations)

    annotationProcessor(platform(libs.spring.boot.dependencies))
    annotationProcessor(libs.spring.boot.configuration.processor)

    testImplementation(project(":tandem-inbox-test"))
    testImplementation(platform(libs.spring.boot.dependencies))
    testImplementation(libs.spring.boot.autoconfigure)
    testImplementation(libs.spring.boot.test)
    testImplementation(libs.spring.web)
    testImplementation(libs.spring.webmvc)
    testImplementation(libs.spring.test)
    testImplementation(libs.spring.tx)
    testImplementation(libs.spring.jdbc)
    testImplementation(libs.jakarta.servlet.api)
    testImplementation(libs.jackson.databind)
    testImplementation(libs.openapi.request.validator.core)
    testImplementation(libs.json.path)
    testImplementation(libs.hamcrest)
    testImplementation(libs.slf4j.api)
    // Test only: the validator's Swagger parser pulls a Jackson 2 below the patched line, and its schema
    // validator a flagged Rhino. Neither reaches the published POM.
    testImplementation(platform(libs.jackson.bom))
    constraints {
        testImplementation(libs.rhino) {
            because("rhino below 1.7.14.1 carries an advisory")
        }
    }
    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testRuntimeOnly(libs.postgresql)
    // GPLv2 with an exception: tests only (HLD-mysql section 7).
    testRuntimeOnly(libs.mysql.connector)
}

// The configuration processor reads META-INF/additional-spring-configuration-metadata.json off the processed
// resources, so they must be there before compileJava runs.
tasks.named("compileJava") {
    inputs.files(tasks.named("processResources"))
}

// The contract's gate (docs/LLD-admin.md section 5): validity, compatibility with the baseline's document,
// frozen problem slugs and server URLs. oasdiff runs from the image the catalog pins, so it needs Docker.
CheckOpenApi.register(project, libs.versions.oasdiff.image)

// The tests read the contract, the problem pages and the configuration page from outside the module: inputs, so a change reruns them.
tasks.withType<Test>().configureEach {
    inputs.file(rootProject.file("docs/admin-api.openapi.yaml")).withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.dir(rootProject.file("site-section/inbox/problems")).withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.file(rootProject.file("guide/configuration.md")).withPathSensitivity(PathSensitivity.RELATIVE)
}

// ---------------------------------------------------------------------------------------------------
// The three Boot lines (docs/LLD-spring.md section 1): the unit tests rerun on the latest 3.x and on 4.x
// with Spring swapped on the runtime classpath, Jackson 2 kept there for the shared test sources.
// ---------------------------------------------------------------------------------------------------
val bootLatestThreeTestRuntimeClasspath: Configuration by configurations.creating
val bootFourTestRuntimeClasspath: Configuration by configurations.creating

dependencies {
    listOf(bootLatestThreeTestRuntimeClasspath to libs.spring.boot.dependencies.v3.latest,
            bootFourTestRuntimeClasspath to libs.spring.boot.dependencies.v4).forEach { (configuration, bom) ->
        configuration(platform(bom))
        configuration(libs.spring.boot.autoconfigure)
        configuration(libs.spring.boot.test)
        configuration(libs.spring.web)
        configuration(libs.spring.webmvc)
        configuration(libs.spring.test)
        configuration(libs.spring.tx)
        configuration(libs.spring.jdbc)
        configuration(libs.jakarta.servlet.api)
        configuration(libs.jackson.databind)
        configuration(libs.openapi.request.validator.core)
        configuration(libs.json.path)
        configuration(libs.hamcrest)
        configuration(libs.slf4j.api)
        configuration(project(":tandem-inbox-core"))
        configuration(project(":tandem-inbox-jdbc"))
        configuration(project(":tandem-inbox-spring"))
        configuration(project(":tandem-inbox-test"))
        configuration(platform(libs.junit.bom))
        configuration(libs.junit.jupiter)
        configuration(libs.junit.platform.launcher)
        configuration(libs.assertj.core)
    }
    bootFourTestRuntimeClasspath(libs.spring.boot.jdbc)
    bootFourTestRuntimeClasspath(libs.spring.boot.transaction)
    constraints {
        "bootLatestThreeTestRuntimeClasspath"(libs.rhino) { because("rhino below 1.7.14.1 carries an advisory") }
        "bootFourTestRuntimeClasspath"(libs.rhino) { because("rhino below 1.7.14.1 carries an advisory") }
    }
}

val sourceSets = the<SourceSetContainer>()
val mainOutput = sourceSets["main"].output
val testOutput = sourceSets["test"].output

val bootLatestThreeTest = tasks.register<Test>("bootLatestThreeTest") {
    description = "Reruns the unit tests against the latest Spring Boot 3.x line."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, bootLatestThreeTestRuntimeClasspath)
    useJUnitPlatform { excludeTags("integration") }
    shouldRunAfter(tasks.named("test"))
}

val bootFourTest = tasks.register<Test>("bootFourTest") {
    description = "Reruns the unit tests against the Spring Boot 4.x line."
    group = "verification"
    testClassesDirs = testOutput.classesDirs
    classpath = files(testOutput, mainOutput, bootFourTestRuntimeClasspath)
    useJUnitPlatform { excludeTags("integration") }
    shouldRunAfter(tasks.named("test"))
}

// ---------------------------------------------------------------------------------------------------
// A stock Boot 4 classpath: Jackson 3 and no Jackson 2 databind, which the matrix above cannot represent
// since its shared test sources need Jackson 2. Its own minimal source set, whose test asserts the absence.
// ---------------------------------------------------------------------------------------------------
val jacksonThree = sourceSets.create("jacksonThreeTest") {
    compileClasspath += mainOutput
    runtimeClasspath += mainOutput
}

listOf("jacksonThreeTestCompileClasspath", "jacksonThreeTestRuntimeClasspath").forEach {
    configurations[it].exclude(group = "com.fasterxml.jackson.core", module = "jackson-databind")
}

dependencies {
    "jacksonThreeTestImplementation"(platform(libs.spring.boot.dependencies.v4))
    "jacksonThreeTestImplementation"(project(":tandem-inbox-spring"))
    "jacksonThreeTestImplementation"(project(":tandem-inbox-test"))
    "jacksonThreeTestImplementation"(libs.spring.boot.autoconfigure)
    "jacksonThreeTestImplementation"(libs.spring.boot.test)
    "jacksonThreeTestImplementation"(libs.spring.web)
    "jacksonThreeTestImplementation"(libs.spring.webmvc)
    "jacksonThreeTestImplementation"(libs.spring.test)
    "jacksonThreeTestImplementation"(libs.spring.tx)
    "jacksonThreeTestImplementation"(libs.jakarta.servlet.api)
    "jacksonThreeTestImplementation"(libs.jackson3.databind)
    "jacksonThreeTestImplementation"(libs.jackson.annotations)
    "jacksonThreeTestImplementation"(libs.slf4j.api)
    "jacksonThreeTestImplementation"(platform(libs.junit.bom))
    "jacksonThreeTestImplementation"(libs.junit.jupiter)
    "jacksonThreeTestImplementation"(libs.assertj.core)
    "jacksonThreeTestRuntimeOnly"(libs.junit.platform.launcher)
}

val jacksonThreeTest = tasks.register<Test>("jacksonThreeTest") {
    description = "Serves each operation on a stock Spring Boot 4 classpath (Jackson 3, no Jackson 2 databind)."
    group = "verification"
    testClassesDirs = jacksonThree.output.classesDirs
    classpath = jacksonThree.runtimeClasspath
    useJUnitPlatform()
    shouldRunAfter(tasks.named("test"))
}

tasks.named("check") {
    dependsOn(bootLatestThreeTest, bootFourTest, jacksonThreeTest)
}
