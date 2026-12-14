pluginManagement {
    repositories {
        // Prefer GCS mirror for proxied Maven Central artifacts; keep portal for Gradle-only plugins.
        maven {
            name = "MavenCentralMirror"
            url = uri("https://maven-central.storage-download.googleapis.com/maven2/")
        }
        gradlePluginPortal()
    }
}

rootProject.name = "sockudo-kotlin"
include("lib")
