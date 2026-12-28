dependencies {
    api(project(":orka-core"))

    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.postgresql)
}
