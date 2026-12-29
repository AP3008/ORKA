import com.diffplug.gradle.spotless.SpotlessExtension
import net.ltgt.gradle.errorprone.CheckSeverity
import net.ltgt.gradle.errorprone.errorprone
import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    alias(libs.plugins.error.prone) apply false
    alias(libs.plugins.spotless) apply false
}

val catalog = libs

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

    tasks.withType<JavaCompile>().configureEach {
        options.release = 21
        options.compilerArgs.add("-Werror")
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging.exceptionFormat = TestExceptionFormat.FULL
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

configure(listOf(project(":orka-spring-boot-starter"), project(":demo"))) {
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
            if (event.message.startsWith("TRADE-OFF:")) {
                logger.lifecycle(event.message.trimEnd())
            }
        }
    }
}
