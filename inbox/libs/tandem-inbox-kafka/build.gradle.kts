description = "Tandem Inbox Kafka adapter: reads Tandem's CloudEvents records and commits offsets after the transaction"

dependencies {
    api(project(":tandem-inbox-core"))
    api(libs.kafka.clients)
    api(libs.slf4j.api)

    testImplementation(platform(libs.testcontainers.bom))
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
}
