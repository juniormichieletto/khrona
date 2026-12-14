plugins {
    `java-library`
    alias(libs.plugins.kotlin.serialization)
}

val compatibilityTest: SourceSet by sourceSets.creating {
    java.srcDir("src/compatibilityTest/kotlin")
}

dependencies {
    api(project(":khrona-core"))
    api(libs.ktor.server.core)
    
    testImplementation(project(":khrona-store-memory"))
    testImplementation(libs.ktor.server.test.host)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.kotlinx.serialization.json)
    "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")

    "compatibilityTestImplementation"(project(":khrona-ktor"))
    "compatibilityTestImplementation"(project(":khrona-store-memory"))
    "compatibilityTestImplementation"(project(":khrona-store-jdbc"))
    "compatibilityTestImplementation"(project(":khrona-store-redis"))
    "compatibilityTestImplementation"(project(":khrona-observability"))
    "compatibilityTestImplementation"(libs.ktor.server.test.host)
    "compatibilityTestImplementation"(libs.h2)
    "compatibilityTestImplementation"(libs.micrometer.core)
    "compatibilityTestImplementation"(libs.opentelemetry.api)
    "compatibilityTestImplementation"(libs.opentelemetry.extension.kotlin)
    "compatibilityTestImplementation"(libs.junit.jupiter)
    "compatibilityTestRuntimeOnly"(libs.logback.classic)
    "compatibilityTestRuntimeOnly"("org.junit.platform:junit-platform-launcher")
}

val compatibilityCheck = tasks.register<Test>("compatibilityTest") {
    group = LifecycleBasePlugin.VERIFICATION_GROUP
    description = "Compiles and runs external-consumer legacy and 1.0 API/SPI compatibility fixtures without internal friend access."
    testClassesDirs = compatibilityTest.output.classesDirs
    classpath = compatibilityTest.runtimeClasspath
    useJUnitPlatform()
}

tasks.named("check") {
    dependsOn(compatibilityCheck)
}

tasks.register<Test>("e2eTest") {
    group = LifecycleBasePlugin.VERIFICATION_GROUP
    description = "Runs Dockerized Ktor project-generator end-to-end tests against locally published Khrona artifacts."
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform {
        includeTags("e2e")
    }
    testLogging {
        showStandardStreams = true
    }
    maxParallelForks = 1
    systemProperty("junit.jupiter.execution.parallel.enabled", "false")
    systemProperty("khrona.version", project.version.toString())
    dependsOn(
        ":khrona-core:publishToMavenLocal",
        ":khrona-ktor:publishToMavenLocal",
        ":khrona-observability:publishToMavenLocal",
        ":khrona-store-memory:publishToMavenLocal",
        ":khrona-store-jdbc:publishToMavenLocal",
        ":khrona-store-redis:publishToMavenLocal"
    )
}
