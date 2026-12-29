plugins {
    `java-test-fixtures`
}

dependencies {
    testFixturesImplementation(platform(libs.spring.boot.dependencies))
    testFixturesImplementation(libs.junit.jupiter)

    testImplementation(libs.archunit)
}
