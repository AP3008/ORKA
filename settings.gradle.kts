rootProject.name = "orka"

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        mavenCentral()
    }
}

include("orka-core", "orka-store-postgres", "orka-spring-boot-starter", "demo", "benchmarks")
