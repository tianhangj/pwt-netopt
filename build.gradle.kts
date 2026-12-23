allprojects {
    group = property("project_group") as String
    version = property("project_version") as String

    repositories {
        mavenCentral()
        maven("https://repo.papermc.io/repository/maven-public/") {
            name = "PaperMC"
        }
    }
}
