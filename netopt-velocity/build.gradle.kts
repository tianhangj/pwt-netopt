plugins {
    java
    id("com.gradleup.shadow") version "9.6.1"
}

val velocityApiVersion = property("velocity_api_version") as String
val nettyVersion = property("netty_version") as String
val sqliteJdbcVersion = property("sqlite_jdbc_version") as String
val junitBomVersion = property("junit_bom_version") as String

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

dependencies {
    implementation(project(":netopt-core"))

    compileOnly("com.velocitypowered:velocity-api:$velocityApiVersion")
    annotationProcessor("com.velocitypowered:velocity-api:$velocityApiVersion")

    // Netty 运行时由 Velocity 提供
    compileOnly("io.netty:netty-transport:$nettyVersion")
    compileOnly("io.netty:netty-buffer:$nettyVersion")
    compileOnly("io.netty:netty-codec:$nettyVersion")
    compileOnly("io.netty:netty-handler:$nettyVersion")

    // SQLite JDBC 打入 ShadowJar，严禁 relocate org.sqlite
    implementation("org.xerial:sqlite-jdbc:$sqliteJdbcVersion")

    testImplementation("com.velocitypowered:velocity-api:$velocityApiVersion")
    testImplementation("io.netty:netty-transport:$nettyVersion")
    testImplementation("io.netty:netty-buffer:$nettyVersion")
    testImplementation("io.netty:netty-codec:$nettyVersion")
    testImplementation("io.netty:netty-handler:$nettyVersion")
    testImplementation(platform("org.junit:junit-bom:$junitBomVersion"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks {
    withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(21)
    }

    test {
        useJUnitPlatform()
        systemProperty("io.netty.leakDetection.level", "PARANOID")
    }

    val copyShadowJarToRootLibs = register<Copy>("copyShadowJarToRootLibs") {
        from(shadowJar.flatMap { it.archiveFile })
        into(rootProject.layout.buildDirectory.dir("libs"))
    }

    shadowJar {
        archiveBaseName.set("pwt-netopt-velocity")
        archiveClassifier.set("")
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
        // 严禁 relocate org.sqlite 与 com.github.luben.zstd，否则会破坏 JNI 原生符号绑定
        mergeServiceFiles()

        // 裁剪非目标服务器架构的 SQLite / Zstd 原生库（保留 Windows x64 + Linux x64，体积可从 ~21 MB 降至 ~4 MB）
        exclude(
            "org/sqlite/native/Mac/**",
            "org/sqlite/native/FreeBSD/**",
            "org/sqlite/native/Linux-Android/**",
            "org/sqlite/native/Linux-Musl/**",
            "org/sqlite/native/Linux/arm*/**",
            "org/sqlite/native/Linux/aarch64/**",
            "org/sqlite/native/Linux/ppc64/**",
            "org/sqlite/native/Linux/riscv64/**",
            "org/sqlite/native/Linux/x86/**",
            "org/sqlite/native/Windows/x86/**",
            "org/sqlite/native/Windows/aarch64/**",
            "org/sqlite/native/Windows/armv7/**",
            "darwin/**",
            "freebsd/**",
            "aix/**",
            "win/x86/**",
            "win/aarch64/**",
            "linux/aarch64/**",
            "linux/arm/**",
            "linux/i386/**",
            "linux/ppc64*/**",
            "linux/s390x/**",
            "linux/riscv64/**",
            "linux/loongarch64/**"
        )

        finalizedBy(copyShadowJarToRootLibs)
    }

    build {
        dependsOn(shadowJar)
    }
}
