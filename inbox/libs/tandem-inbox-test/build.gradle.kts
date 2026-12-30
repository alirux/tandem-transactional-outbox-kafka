description = "Tandem Inbox test support: in-memory collaborators, contract kits and the Testcontainers helper"

dependencies {
    api(project(":tandem-inbox-core"))
    api(project(":tandem-inbox-jdbc"))
    api(platform(libs.testcontainers.bom))
    api(libs.testcontainers.postgresql)
    // The container only: its driver is GPLv2 with an exception, and comes from who uses mysql() (LLD-mysql section 8).
    api(libs.testcontainers.mysql)
    api(libs.testcontainers.kafka)
    api(libs.kafka.clients)
    implementation(libs.postgresql)
    // Minimums for what kafka-clients and Testcontainers bring, as in tandem-inbox-kafka.
    constraints {
        api(libs.lz4.java) {
            because("CVE remediation: lz4-java below 1.11.4 carries advisories")
        }
        api(libs.snappy.java) {
            because("CVE remediation: snappy-java below 1.1.10.9 carries advisories")
        }
        api(libs.commons.compress) {
            because("CVE remediation: commons-compress below 1.26.0 carries advisories")
        }
    }
}
