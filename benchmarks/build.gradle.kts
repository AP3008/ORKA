plugins {
    application
}

application {
    mainClass = "io.github.ap3008.orka.benchmarks.Benchmark"
}

dependencies {
    implementation(project(":demo"))
    implementation(testFixtures(project(":demo")))
    implementation(project(":orka-spring-boot-starter"))
    implementation(platform(libs.spring.boot.dependencies))
    implementation(libs.hdrhistogram)
    implementation(libs.spring.boot.starter.jackson)
    implementation(libs.spring.boot.starter.kafka)
    implementation(libs.testcontainers.kafka)
    implementation(libs.testcontainers.postgresql)

    "integrationTestImplementation"(testFixtures(project(":orka-core")))
    "integrationTestImplementation"(libs.testcontainers.kafka)
    "integrationTestImplementation"(libs.testcontainers.postgresql)
}

val orkaVersion = "orka.version" to project.version

tasks.named<JavaExec>("run") {
    systemProperties(orkaVersion)
}

tasks.withType<Test>().configureEach {
    systemProperties(orkaVersion)
}
