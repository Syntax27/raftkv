plugins {
    application
}

description = "Java client library and command line tool."

dependencies {
    api(project(":net"))
}

application {
    mainClass = "dev.pratham.raftkv.client.Cli"
    applicationName = "raftkv"
}
