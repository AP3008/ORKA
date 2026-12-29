plugins {
    `java-test-fixtures`
}

dependencies {
    testFixturesImplementation(platform(libs.spring.boot.dependencies))
    testFixturesImplementation(libs.junit.jupiter)

    testImplementation(libs.archunit)
}

(components["java"] as AdhocComponentWithVariants).run {
    listOf("testFixturesApiElements", "testFixturesRuntimeElements", "testFixturesSourcesElements").forEach {
        withVariantsFromConfiguration(configurations[it]) { skip() }
    }
}
