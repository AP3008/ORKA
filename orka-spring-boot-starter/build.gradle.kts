dependencies {
    api(project(":orka-core"))
    implementation(project(":orka-store-postgres"))
    annotationProcessor(platform(libs.spring.boot.dependencies))
    annotationProcessor(libs.spring.boot.configuration.processor)
    compileOnly(platform(libs.spring.boot.dependencies))
    compileOnly(libs.micrometer.core)
    compileOnly(libs.spring.boot.starter.jdbc)
    compileOnly(libs.spring.boot.starter.kafka)

    testImplementation(testFixtures(project(":orka-core")))
    testImplementation(libs.archunit)
    testImplementation(libs.kotlin.stdlib)
    testImplementation(libs.reactor.core)
    testImplementation(libs.spring.boot.starter.flyway)
    testImplementation(libs.spring.boot.starter.jdbc)
    testImplementation(libs.spring.boot.starter.kafka)
    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.postgresql)

    "integrationTestImplementation"(testFixtures(project(":orka-core")))
    "integrationTestImplementation"(libs.kafka.clients)
    "integrationTestImplementation"(libs.micrometer.core)
    "integrationTestImplementation"(libs.spring.boot.starter.jackson)
    "integrationTestImplementation"(libs.testcontainers.kafka)
}

tasks.compileJava {
    options.isIncremental = false
}

tasks.named<Test>("integrationTest") {
    systemProperty("orka.withoutMicrometer", classpath.filter { !it.name.startsWith("micrometer-core-") }.asPath)
}
