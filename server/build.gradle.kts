plugins {
    application
}

description = "RaftKV node process."

dependencies {
    api(project(":net"))
    api(project(":storage"))
    runtimeOnly(libs.logback.classic)
}

application {
    mainClass = "dev.pratham.raftkv.server.Main"
    applicationName = "raftkv-server"
    applicationDefaultJvmArgs = listOf("-Xms256m", "-Xmx1g")
}
