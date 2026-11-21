description = "Tandem Inbox OpenTelemetry adapter: one consumer span per record, child of the producer's trace"

dependencies {
    api(project(":tandem-inbox-core"))
    // Only the API: the SDK is the application's choice, as with any OpenTelemetry instrumentation.
    api(libs.opentelemetry.api)

    // A real SDK exporting into memory, so the tests assert spans really exported with their parents.
    testImplementation(platform(libs.opentelemetry.bom))
    testImplementation(libs.opentelemetry.sdk)
    testImplementation(libs.opentelemetry.sdk.testing)
    testImplementation(project(":tandem-inbox-test"))
}
