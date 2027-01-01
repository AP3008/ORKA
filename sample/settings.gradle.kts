rootProject.name = "orka-sample"

val orkaRepository = providers.gradleProperty("orkaRepository").get()

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        mavenCentral()
        when (orkaRepository) {
            "mavenCentral" -> {}
            "mavenLocal" -> exclusiveContent {
                forRepository { mavenLocal() }
                filter { includeGroup("io.github.ap3008") }
            }
            else -> error("orkaRepository must be mavenLocal or mavenCentral, not $orkaRepository")
        }
    }
}
