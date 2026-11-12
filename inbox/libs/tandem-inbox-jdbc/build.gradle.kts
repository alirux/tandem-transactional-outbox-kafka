description = "Tandem Inbox JDBC adapter: the high-water mark store, written in the transaction of the effect"

dependencies {
    api(project(":tandem-inbox-core"))

    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.postgresql)
}
