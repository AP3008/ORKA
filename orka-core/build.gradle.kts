plugins {
    `java-test-fixtures`
}

dependencies {
    testImplementation(libs.archunit)
}

(components["java"] as AdhocComponentWithVariants).run {
    listOf("testFixturesApiElements", "testFixturesRuntimeElements", "testFixturesSourcesElements").forEach {
        withVariantsFromConfiguration(configurations[it]) { skip() }
    }
}
