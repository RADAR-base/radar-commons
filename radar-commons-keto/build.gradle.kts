description = "Coroutine client library for Ory Keto"

dependencies {
    // Kotlin Coroutines
    api(platform(libs.kotlinx.coroutines.bom))
    api(libs.kotlinx.coroutines.core)

    implementation(libs.kotlinx.serialization.json)

    // Testing
    testImplementation(libs.testcontainers)
    testRuntimeOnly(libs.slf4j.simple)
}
