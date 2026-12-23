plugins {
    `java-library`
}

val nettyVersion = property("netty_version") as String
val zstdJniVersion = property("zstd_jni_version") as String
val slf4jVersion = property("slf4j_version") as String
val junitBomVersion = property("junit_bom_version") as String

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
    withSourcesJar()
}

dependencies {
    // 严禁引入 Minecraft / Fabric / Velocity 依赖
    compileOnly("io.netty:netty-transport:$nettyVersion")
    compileOnly("io.netty:netty-buffer:$nettyVersion")
    compileOnly("io.netty:netty-codec:$nettyVersion")
    compileOnly("io.netty:netty-handler:$nettyVersion")
    compileOnly("org.slf4j:slf4j-api:$slf4jVersion")

    api("com.github.luben:zstd-jni:$zstdJniVersion")

    testImplementation("io.netty:netty-transport:$nettyVersion")
    testImplementation("io.netty:netty-buffer:$nettyVersion")
    testImplementation("io.netty:netty-codec:$nettyVersion")
    testImplementation("io.netty:netty-handler:$nettyVersion")
    testImplementation("org.slf4j:slf4j-simple:$slf4jVersion")
    testImplementation(platform("org.junit:junit-bom:$junitBomVersion"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(21)
}

val copyJarToRootLibs = tasks.register<Copy>("copyJarToRootLibs") {
    from(tasks.jar.flatMap { it.archiveFile })
    into(rootProject.layout.buildDirectory.dir("libs"))
}

tasks.jar {
    finalizedBy(copyJarToRootLibs)
}

tasks.test {
    useJUnitPlatform()
    systemProperty("io.netty.leakDetection.level", "PARANOID")
    systemProperty("io.netty.leakDetection.targetRecords", "32")
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}
