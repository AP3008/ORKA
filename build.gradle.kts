import com.diffplug.gradle.spotless.SpotlessExtension
import com.vanniktech.maven.publish.JavaLibrary
import com.vanniktech.maven.publish.JavadocJar
import com.vanniktech.maven.publish.MavenPublishBaseExtension
import com.vanniktech.maven.publish.SourcesJar
import net.ltgt.gradle.errorprone.CheckSeverity
import net.ltgt.gradle.errorprone.errorprone
import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    alias(libs.plugins.error.prone) apply false
    alias(libs.plugins.maven.publish) apply false
    alias(libs.plugins.spotless) apply false
}

val catalog = libs

val checkTestPostgres = tasks.register("checkTestPostgres") {
    description = "Checks that tests create PostgreSQL containers only through TestVersions."
    group = "verification"
    val testVersions = file("orka-core/src/testFixtures/java/io/github/ap3008/orka/core/testing/TestVersions.java")
    val testSources = files(subprojects.map { fileTree(it.file("src")) { include("**/*.java"); exclude("main/**") } })
    doLast {
        val creation = Regex("""\b(new|extends)\s+[\w.]*PostgreSQLContainer\b|\bPostgreSQLContainer\s*(<.*>)?\s*::\s*new\b|"postgres:""")
        listOf(
            "new PostgreSQLContainer(image)",
            "new org.testcontainers.containers.PostgreSQLContainer<>(image)",
            "class Database extends PostgreSQLContainer {",
            "PostgreSQLContainer::new",
            "new GenericContainer<>(\"postgres:18\")",
        ).forEach { check(creation.containsMatchIn(it)) { "checkTestPostgres no longer finds: $it" } }
        val creators = testSources.filter { creation.containsMatchIn(it.readText()) }.files
        check(testVersions in creators) { "checkTestPostgres no longer finds the container in $testVersions" }
        val wrong = creators - testVersions
        check(wrong.isEmpty()) {
            "Use TestVersions.postgres() instead of creating a PostgreSQL container in:\n" + wrong.joinToString("\n")
        }
    }
}

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "net.ltgt.errorprone")
    apply(plugin = "com.diffplug.spotless")

    group = "io.github.ap3008"
    version = "0.1.0-SNAPSHOT"

    configure<JavaPluginExtension> {
        toolchain.languageVersion = JavaLanguageVersion.of(25)
    }

    configure<SpotlessExtension> {
        java {
            googleJavaFormat()
        }
    }

    dependencies {
        "errorprone"(catalog.error.prone)
        "testImplementation"(platform(catalog.spring.boot.dependencies))
        "testImplementation"(catalog.junit.jupiter)
        "testRuntimeOnly"(catalog.junit.platform.launcher)
    }

    tasks.named("check") {
        dependsOn(checkTestPostgres)
    }

    tasks.withType<JavaCompile>().configureEach {
        options.release = 21
        options.compilerArgs.add("-Werror")
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging.exceptionFormat = TestExceptionFormat.FULL
        systemProperties(providers.systemPropertiesPrefixedBy("orka.random.").get())
        systemProperties(providers.systemPropertiesPrefixedBy("orka.test.").get())
        providers.systemProperty("orka.test.java").orNull?.let { java ->
            javaLauncher = project.the<JavaToolchainService>().launcherFor {
                languageVersion = JavaLanguageVersion.of(java)
            }
        }
        addTestOutputListener { _, event ->
            if (event.message.startsWith("RANDOM RUNS:") || event.message.startsWith("TESTED ON:")) {
                logger.lifecycle(event.message.trimEnd())
            }
        }
    }
}

configure(subprojects.filter { it.name.startsWith("orka-") }) {
    dependencies {
        "api"(catalog.jspecify)
        "errorprone"(catalog.nullaway)
    }

    tasks.withType<JavaCompile>().configureEach {
        val severity = if (name == "compileJava") CheckSeverity.ERROR else CheckSeverity.OFF
        options.errorprone {
            check("NullAway", severity)
            check("RequireExplicitNullMarking", severity)
            option("NullAway:OnlyNullMarked", "true")
        }
    }
}

mapOf(
    "orka-core" to "Holds a failed Kafka event and the later events with its key, and retries them in order.",
    "orka-store-postgres" to "Keeps ORKA's held events in PostgreSQL.",
    "orka-spring-boot-starter" to "Spring Boot starter that adds ORKA to an application's Spring Kafka listeners.",
).forEach { (module, summary) ->
    project(":$module") {
        apply(plugin = "com.vanniktech.maven.publish")

        configure<JavaPluginExtension> {
            withJavadocJar()
        }

        tasks.named<Javadoc>("javadoc") {
            val hasPublicTypes = source.any { it.readText().contains("\npublic ") }
            isFailOnError = hasPublicTypes
        }

        configure<MavenPublishBaseExtension> {
            configure(JavaLibrary(JavadocJar.None(), SourcesJar.Sources()))
            publishToMavenCentral(automaticRelease = false)
            signAllPublications()
            pom {
                name = module
                description = summary
                url = "https://github.com/AP3008/ORKA"
                licenses {
                    license {
                        name = "Apache-2.0"
                        url = "https://www.apache.org/licenses/LICENSE-2.0.txt"
                    }
                }
                developers {
                    developer {
                        id = "AP3008"
                        name = "AP3008"
                        url = "https://github.com/AP3008"
                    }
                }
                scm {
                    url = "https://github.com/AP3008/ORKA"
                    connection = "scm:git:https://github.com/AP3008/ORKA.git"
                    developerConnection = "scm:git:ssh://git@github.com/AP3008/ORKA.git"
                }
            }
        }

        configure<PublishingExtension> {
            publications.withType<MavenPublication>().configureEach {
                versionMapping {
                    allVariants {
                        fromResolutionResult()
                    }
                }
            }
        }
    }
}

project(":orka-spring-boot-starter") {
    tasks.named<Test>("test") {
        inputs.files(rootProject.subprojects.map { it.tasks.withType<GenerateMavenPom>() })
        inputs.files(rootProject.subprojects.map { it.tasks.withType<GenerateModuleMetadata>() })
    }
}

configure(listOf(project(":orka-spring-boot-starter"), project(":demo"), project(":benchmarks"))) {
    val integrationTest = the<SourceSetContainer>().create("integrationTest")

    configurations["integrationTestImplementation"].extendsFrom(configurations["testImplementation"])
    configurations["integrationTestRuntimeOnly"].extendsFrom(configurations["testRuntimeOnly"])

    dependencies {
        "integrationTestImplementation"(project(path))
    }

    tasks.register<Test>("integrationTest") {
        description = "Runs the tests that need Kafka."
        group = "verification"
        testClassesDirs = integrationTest.output.classesDirs
        classpath = integrationTest.runtimeClasspath
        addTestOutputListener { _, event ->
            if (listOf("TRADE-OFF:", "CRASH:", "RANDOM KILLS:", "FROZEN INSTANCE:").any { event.message.startsWith(it) }) {
                logger.lifecycle(event.message.trimEnd())
            }
        }
    }
}
