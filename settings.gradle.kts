pluginManagement {
    // The local Neton composite consumes IO KLIBs built with Kotlin 2.5.
    (gradle.parent?.extra?.properties?.get("netonstream.local.kotlin") as? String)?.let { version ->
        resolutionStrategy.eachPlugin {
            if (requested.id.id == "org.jetbrains.kotlin.multiplatform") useVersion(version)
        }
    }
    repositories { gradlePluginPortal(); mavenCentral() }
}
dependencyResolutionManagement {
    repositories {
        // -PreleaseRepositories=<dir>,<dir>…: unreleased dependencies from local Maven repositories (a release
        // candidate's, in CI), ahead of Maven Central.
        providers.gradleProperty("releaseRepositories").orNull?.split(",")?.forEach { path ->
            maven { url = uri(path) }
        }
        mavenCentral()
    }
}
rootProject.name = "websocket-build"
include(":websocket")

// Autobahn drivers and benchmarks (SPEC §10).
include(":websocket-bench")
