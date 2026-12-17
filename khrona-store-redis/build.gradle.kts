plugins {
    `java-library`
    kotlin("jvm")
    alias(libs.plugins.kotlin.serialization)
}

dependencies {
    api(project(":khrona-core"))
    api(libs.lettuce.core)
    implementation(libs.kotlinx.serialization.json)
    implementation(libs.slf4j.api)

    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.slf4j.simple)
    testImplementation(testFixtures(project(":khrona-core")))
    testImplementation(libs.testcontainers.junit)
    "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")
}
