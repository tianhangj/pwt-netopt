plugins {
    id("net.fabricmc.fabric-loom") version "1.19.7"
}

val minecraftVersion = property("minecraft_version") as String
val loaderVersion = property("loader_version") as String
val fabricApiVersion = property("fabric_api_version") as String
val zstdJniVersion = property("zstd_jni_version") as String
val jctoolsVersion = property("jctools_version") as String
val junitBomVersion = property("junit_bom_version") as String

base {
    archivesName.set("pwt-netopt-fabric")
}

sourceSets.test { java.srcDir(rootProject.file("tools/replay/common")) }

tasks.register<JavaExec>("generateReplay") {
    group = "verification"
    description = "Build offline transport traces from an aggregate profile and a local 26.1.2 Overworld"
    classpath = sourceSets.test.get().runtimeClasspath
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(25)) })
    mainClass.set("pwt.netopt.replay.GenerateReplay")
    workingDir = rootDir
    maxHeapSize = "3g"
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(25))
    }
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
    withSourcesJar()
}

dependencies {
    minecraft("com.mojang:minecraft:$minecraftVersion")
    implementation("net.fabricmc:fabric-loader:$loaderVersion")
    implementation("net.fabricmc.fabric-api:fabric-api:$fabricApiVersion")

    implementation(project(":netopt-core"))
    include(project(":netopt-core"))

    implementation("com.github.luben:zstd-jni:$zstdJniVersion")
    include("com.github.luben:zstd-jni:$zstdJniVersion")

    implementation("org.jctools:jctools-core:$jctoolsVersion")
    include("org.jctools:jctools-core:$jctoolsVersion")

    testImplementation(platform("org.junit:junit-bom:$junitBomVersion"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks {
    processResources {
        val ver = project.version.toString()
        val mcVer = minecraftVersion
        val loaderVer = loaderVersion
        inputs.property("version", ver)
        inputs.property("minecraft_version", mcVer)
        inputs.property("loader_version", loaderVer)

        filesMatching("fabric.mod.json") {
            expand(
                "version" to ver,
                "minecraft_version" to mcVer,
                "loader_version" to loaderVer
            )
        }
    }

    withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(25)
    }

    test {
        useJUnitPlatform()
        systemProperty("io.netty.leakDetection.level", "PARANOID")
        systemProperty("io.netty.leakDetection.targetRecords", "32")
        jvmArgs("--enable-native-access=ALL-UNNAMED")
    }

    val copyJarToRootLibs = register<Copy>("copyJarToRootLibs") {
        from(jar.flatMap { it.archiveFile })
        into(rootProject.layout.buildDirectory.dir("libs"))
    }

    jar {
        finalizedBy(copyJarToRootLibs)
    }
}
