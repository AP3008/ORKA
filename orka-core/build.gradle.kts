plugins {
    `java-test-fixtures`
    alias(libs.plugins.pitest)
}

dependencies {
    testFixturesImplementation(platform(libs.spring.boot.dependencies))
    testFixturesImplementation(libs.junit.jupiter)
    testFixturesImplementation(libs.testcontainers.postgresql)

    testImplementation(libs.archunit)
}

pitest {
    pitestVersion = libs.versions.pitest
    junit5PluginVersion = libs.versions.junit5.pitest.plugin
    targetClasses = setOf("io.github.ap3008.orka.core.*")
    excludedTestClasses = setOf("*.RandomRunsTest", "*.RandomRunsSafeguardTest", "*.ModuleRulesTest")
    mutationThreshold = 90
    outputFormats = setOf("HTML", "XML")
    timestampedReports = false
}

(components["java"] as AdhocComponentWithVariants).run {
    listOf("testFixturesApiElements", "testFixturesRuntimeElements", "testFixturesSourcesElements").forEach {
        withVariantsFromConfiguration(configurations[it]) { skip() }
    }
}
