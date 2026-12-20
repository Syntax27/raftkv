import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    base
}

val libs = extensions.getByType<VersionCatalogsExtension>().named("libs")
fun lib(alias: String) = libs.findLibrary(alias).get()

subprojects {
    apply(plugin = "java-library")

    group = "dev.pratham.raftkv"
    version = "0.1.0"

    repositories {
        mavenCentral()
    }

    tasks.withType<JavaCompile>().configureEach {
        options.release = 21
        options.encoding = "UTF-8"
        options.compilerArgs.addAll(listOf("-Xlint:unchecked", "-Xlint:deprecation"))
    }

    dependencies {
        "implementation"(lib("slf4j-api"))
        "testImplementation"(platform(lib("junit-bom")))
        "testImplementation"(lib("junit-jupiter"))
        "testImplementation"(lib("assertj"))
        "testRuntimeOnly"(lib("junit-launcher"))
        "testRuntimeOnly"(lib("logback-classic"))
    }

    tasks.named<Test>("test") {
        useJUnitPlatform {
            excludeTags("process")
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        maxHeapSize = "2g"
        testLogging {
            events("failed", "skipped")
            exceptionFormat = TestExceptionFormat.FULL
            showStandardStreams = false
        }
        // Forward replay/size knobs, e.g. ./gradlew :harness:test -Dseed=1234
        for (key in listOf("seed", "chaos.seeds", "chaos.durationMs", "process.durationMs")) {
            providers.systemProperty(key).orNull?.let { systemProperty(key, it) }
        }
    }
}
