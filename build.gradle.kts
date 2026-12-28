import org.gradle.api.tasks.testing.logging.TestExceptionFormat

val catalog = libs

subprojects {
    apply(plugin = "java-library")

    group = "io.github.ap3008"
    version = "0.1.0-SNAPSHOT"

    configure<JavaPluginExtension> {
        toolchain.languageVersion = JavaLanguageVersion.of(25)
    }

    dependencies {
        "testImplementation"(platform(catalog.spring.boot.dependencies))
        "testImplementation"(catalog.junit.jupiter)
        "testRuntimeOnly"(catalog.junit.platform.launcher)
    }

    tasks.withType<JavaCompile>().configureEach {
        options.release = 21
        options.compilerArgs.add("-Xpkginfo:always")
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging.exceptionFormat = TestExceptionFormat.FULL
    }
}
