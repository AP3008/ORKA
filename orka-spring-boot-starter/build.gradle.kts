dependencies {
    api(project(":orka-core"))
    implementation(project(":orka-store-postgres"))

    "integrationTestImplementation"(libs.kafka.clients)
    "integrationTestImplementation"(libs.testcontainers.kafka)
}
