description = "Tandem Inbox test support: in-memory collaborators, contract kits and the Testcontainers helper"

dependencies {
    api(project(":tandem-inbox-core"))
    api(project(":tandem-inbox-jdbc"))
    api(platform(libs.testcontainers.bom))
    api(libs.testcontainers.postgresql)
    api(libs.testcontainers.kafka)
    api(libs.kafka.clients)
    implementation(libs.postgresql)
}
