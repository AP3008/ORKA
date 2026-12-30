dependencies {
    implementation(project(":orka-spring-boot-starter"))
    implementation(platform(libs.spring.boot.dependencies))
    implementation(libs.spring.boot.starter.jackson)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.kafka)
    runtimeOnly(libs.postgresql)

    "integrationTestImplementation"(testFixtures(project(":orka-core")))
    "integrationTestImplementation"(libs.spring.boot.starter.jdbc)
    "integrationTestImplementation"(libs.spring.boot.starter.kafka)
    "integrationTestImplementation"(libs.spring.boot.starter.test)
    "integrationTestImplementation"(libs.spring.boot.testcontainers)
    "integrationTestImplementation"(libs.testcontainers.kafka)
    "integrationTestImplementation"(libs.testcontainers.postgresql)
}

tasks.named<Test>("integrationTest") {
    systemProperty("demo.classpath", classpath.asPath)
    systemProperty("junit.jupiter.execution.parallel.enabled", "true")
    systemProperty("junit.jupiter.execution.parallel.config.strategy", "fixed")
    systemProperty("junit.jupiter.execution.parallel.config.fixed.parallelism", "5")
    addTestOutputListener { _, event ->
        if (event.message.startsWith("CRASH:")) logger.lifecycle(event.message.trimEnd())
    }
}
