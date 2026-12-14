import java.util.Base64

plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)
    alias(libs.plugins.animalsniffer)
    `java-library`
    `maven-publish`
    signing
}

group = "io.sockudo"
version = "2.3.1"

repositories {
    // Prefer GCS mirror over repo.maven.apache.org to avoid CI 429 rate limits.
    maven {
        name = "MavenCentralMirror"
        url = uri("https://maven-central.storage-download.googleapis.com/maven2/")
    }
    mavenCentral()
}

dependencies {
    api(libs.coroutines.core)
    api(libs.kotlinx.serialization.json)
    api(libs.okhttp)
    implementation(libs.msgpack.core)
    implementation(libs.okio)
    implementation(libs.protobuf.java)
    implementation(libs.tweetnacl)
    implementation(libs.vcdiff)
    runtimeOnly(libs.slf4j.nop)

    testImplementation(libs.kotlin.test)
    testImplementation(libs.coroutines.test)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.okhttp.mockwebserver)

    signature(libs.android.api26.signature) {
        artifact {
            type = "signature"
        }
    }
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17

    withJavadocJar()
    withSourcesJar()
}

kotlin {
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
        freeCompilerArgs.add("-Xjsr305=strict")
    }
}

tasks.named<Test>("test") {
    useJUnitPlatform()
}

// Fail on JDK APIs missing from Android API 26, the minimum supported Android version.
animalsniffer {
    sourceSets = listOf(project.sourceSets.main.get())
    failWithoutSignatures = true
}

publishing {
    publications {
        create<MavenPublication>("mavenJava") {
            from(components["java"])
            artifactId = "sockudo-kotlin"

            pom {
                name.set("sockudo-kotlin")
                description.set("Sockudo Kotlin client port.")
                url.set("https://github.com/sockudo/sockudo/tree/master/client-sdks/sockudo-kotlin")
                licenses {
                    license {
                        name.set("MIT")
                        url.set("https://opensource.org/licenses/MIT")
                    }
                }
                developers {
                    developer {
                        id.set("sockudo")
                        name.set("Sockudo")
                    }
                }
                scm {
                    connection.set("scm:git:https://github.com/sockudo/sockudo.git")
                    developerConnection.set("scm:git:ssh://git@github.com/sockudo/sockudo.git")
                    url.set("https://github.com/sockudo/sockudo/tree/master/client-sdks/sockudo-kotlin")
                }
            }
        }
    }

    repositories {
        maven {
            name = "mavenCentral"
            val releasesRepoUrl =
                uri("https://ossrh-staging-api.central.sonatype.com/service/local/staging/deploy/maven2/")
            val snapshotsRepoUrl = uri("https://central.sonatype.com/repository/maven-snapshots/")
            url = if (version.toString().endsWith("SNAPSHOT")) snapshotsRepoUrl else releasesRepoUrl
            credentials {
                username =
                    (findProperty("mavenCentralUsername") as String?)
                        ?: System.getenv("MAVEN_CENTRAL_USERNAME")
                        ?: ""
                password =
                    (findProperty("mavenCentralPassword") as String?)
                        ?: System.getenv("MAVEN_CENTRAL_PASSWORD")
                        ?: ""
            }
        }
    }
}

signing {
    fun normalizeSigningKey(key: String?): String? {
        if (key.isNullOrBlank()) {
            return key
        }
        val normalized = key.replace("\\n", "\n").trim()
        if (normalized.startsWith("-----BEGIN PGP PRIVATE KEY BLOCK-----")) {
            return normalized
        }
        return runCatching {
            String(Base64.getDecoder().decode(normalized), Charsets.UTF_8)
                .replace("\\n", "\n")
                .trim()
        }.getOrElse { normalized }
    }

    val signingKey =
        normalizeSigningKey((findProperty("signingInMemoryKey") as String?) ?: System.getenv("MAVEN_GPG_PRIVATE_KEY"))
    val signingPassword =
        (findProperty("signingInMemoryKeyPassword") as String?) ?: System.getenv("MAVEN_GPG_PASSPHRASE")

    isRequired = !signingKey.isNullOrBlank()

    if (!signingKey.isNullOrBlank()) {
        useInMemoryPgpKeys(signingKey, signingPassword)
        sign(publishing.publications["mavenJava"])
    }
}
