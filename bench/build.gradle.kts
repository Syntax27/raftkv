description = "Write latency and leader re-election benchmarks against real processes."

dependencies {
    implementation(project(":harness"))
    implementation(libs.hdrhistogram)
}

val resultsDir = layout.projectDirectory.dir("results")

fun registerBench(name: String, mainClassName: String) = tasks.register<JavaExec>(name) {
    group = "benchmark"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass = mainClassName
    workingDir = rootDir
    args("--out", resultsDir.asFile.absolutePath)
    providers.gradleProperty("benchArgs").orNull?.let { args(it.split(" ")) }
    dependsOn(":server:classes")
}

registerBench("writeLatency", "dev.pratham.raftkv.bench.WriteLatencyBench")
registerBench("readLatency", "dev.pratham.raftkv.bench.ReadLatencyBench")
registerBench("electionTime", "dev.pratham.raftkv.bench.ElectionTimeBench")
