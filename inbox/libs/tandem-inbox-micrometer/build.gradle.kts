description = "Tandem Inbox Micrometer adapter: the inbox's metrics on a MeterRegistry"

dependencies {
    api(project(":tandem-inbox-core"))
    // Not optional here: Micrometer is the reason this module exists (docs/LLD-observability.md section 1).
    api(libs.micrometer.core)

    testImplementation(project(":tandem-inbox-test"))
}
