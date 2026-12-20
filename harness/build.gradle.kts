description = "Deterministic simulation, fault injection and history checkers."

dependencies {
    api(project(":server"))
    api(project(":client"))
    implementation(libs.logback.classic)
}

val processChaosTest by tasks.registering(Test::class) {
    description = "Chaos run against real JVMs with kill -9 and proxy partitions (slow)."
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform {
        includeTags("process")
    }
    shouldRunAfter(tasks.test)
}

tasks.register<JavaExec>("chaos") {
    description = "Runs simulated chaos seeds: ./gradlew :harness:chaos --args='1..50 [durationMs]'"
    group = "verification"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass = "dev.pratham.raftkv.harness.sim.ChaosRunner"
    jvmArgs("-Dlogback.configurationFile=" + file("src/test/resources/logback-test.xml").absolutePath)
}
