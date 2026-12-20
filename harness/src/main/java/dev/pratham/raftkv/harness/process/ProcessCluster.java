package dev.pratham.raftkv.harness.process;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A cluster of real {@code raftkv-server} JVMs on localhost. Every peer link goes through a
 * {@link LinkProxy}, so the test can partition the network, and nodes are killed with
 * {@link Process#destroyForcibly()} ({@code kill -9} on Unix, TerminateProcess on Windows).
 */
public final class ProcessCluster implements AutoCloseable {

    private static final Pattern ROLE = Pattern.compile("\"role\":\"(\\w+)\"");
    private static final Pattern TERM = Pattern.compile("\"term\":(\\d+)");

    private final int size;
    private final Path baseDir;
    private final List<String> extraArgs;
    private final Map<Integer, Integer> peerPorts = new TreeMap<>();
    private final Map<Integer, Integer> clientPorts = new TreeMap<>();
    private final Map<Integer, Integer> adminPorts = new TreeMap<>();
    private final Map<Long, LinkProxy> proxies = new HashMap<>();
    private final Map<Integer, Process> processes = new TreeMap<>();
    private final Set<Integer> usedPorts = new HashSet<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(200)).build();

    /**
     * @param extraArgs extra {@code --key=value} settings for every node, e.g. {@code --fsync=never}
     */
    public ProcessCluster(int size, Path baseDir, List<String> extraArgs) throws IOException {
        this.size = size;
        this.baseDir = baseDir;
        this.extraArgs = List.copyOf(extraArgs);
        Files.createDirectories(baseDir);
        for (int id = 1; id <= size; id++) {
            peerPorts.put(id, freePort());
            clientPorts.put(id, freePort());
            adminPorts.put(id, freePort());
        }
        for (int from = 1; from <= size; from++) {
            for (int to = 1; to <= size; to++) {
                if (from != to) {
                    proxies.put(link(from, to), new LinkProxy(new InetSocketAddress("127.0.0.1", peerPorts.get(to))));
                }
            }
        }
    }

    public void start() {
        for (int id = 1; id <= size; id++) {
            launch(id);
        }
    }

    public Collection<Integer> ids() {
        return peerPorts.keySet();
    }

    public List<String> clientAddresses() {
        return clientPorts.values().stream().map(p -> "127.0.0.1:" + p).toList();
    }

    // ---------------------------------------------------------------- processes

    private void launch(int id) {
        StringBuilder peers = new StringBuilder();
        for (int other = 1; other <= size; other++) {
            int port = other == id ? peerPorts.get(id) : proxies.get(link(id, other)).port();
            peers.append(peers.isEmpty() ? "" : ",").append(other).append("@127.0.0.1:").append(port);
        }
        List<String> cmd = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx512m",
                "-XX:+UseSerialGC",
                "-cp", System.getProperty("java.class.path"),
                "dev.pratham.raftkv.server.Main",
                "--node.id=" + id,
                "--peers=" + peers,
                "--client.port=" + clientPorts.get(id),
                "--admin.port=" + adminPorts.get(id),
                "--data.dir=" + baseDir.resolve("node-" + id)));
        cmd.addAll(extraArgs);
        try {
            Process p = new ProcessBuilder(cmd)
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(baseDir.resolve("node-" + id + ".log").toFile()))
                    .start();
            processes.put(id, p);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Hard kill: no shutdown hooks, nothing flushed. */
    public void kill(int id) {
        Process p = processes.remove(id);
        if (p != null) {
            p.destroyForcibly();
            try {
                p.waitFor();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public void restart(int id) {
        if (!processes.containsKey(id)) {
            launch(id);
        }
    }

    public boolean isRunning(int id) {
        return processes.containsKey(id);
    }

    // ---------------------------------------------------------------- network

    public void cut(int from, int to) {
        proxies.get(link(from, to)).cut();
    }

    public void partition(List<Set<Integer>> groups) {
        for (Set<Integer> a : groups) {
            for (Set<Integer> b : groups) {
                if (a != b) {
                    for (int x : a) {
                        for (int y : b) {
                            cut(x, y);
                        }
                    }
                }
            }
        }
    }

    public void isolate(int id) {
        for (int other : ids()) {
            if (other != id) {
                cut(id, other);
                cut(other, id);
            }
        }
    }

    public void heal() {
        proxies.values().forEach(LinkProxy::restore);
    }

    // ---------------------------------------------------------------- status

    /** Raw JSON from {@code /status}, or empty if the node does not answer. */
    public Optional<String> status(int id) {
        if (!processes.containsKey(id)) {
            return Optional.empty();
        }
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + adminPorts.get(id) + "/status"))
                    .timeout(Duration.ofMillis(300)).build();
            return Optional.of(http.send(req, HttpResponse.BodyHandlers.ofString()).body());
        } catch (IOException e) {
            return Optional.empty();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    /** The reachable leader with the highest term. */
    public Optional<Integer> leader() {
        int best = -1;
        long bestTerm = -1;
        for (int id : ids()) {
            Optional<String> s = status(id);
            if (s.isEmpty()) {
                continue;
            }
            Matcher role = ROLE.matcher(s.get());
            Matcher term = TERM.matcher(s.get());
            if (role.find() && term.find() && role.group(1).equals("LEADER")) {
                long t = Long.parseLong(term.group(1));
                if (t > bestTerm) {
                    bestTerm = t;
                    best = id;
                }
            }
        }
        return best < 0 ? Optional.empty() : Optional.of(best);
    }

    public int awaitLeader(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Optional<Integer> l = leader();
            if (l.isPresent()) {
                return l.get();
            }
            Thread.sleep(20);
        }
        throw new IllegalStateException("no leader within " + timeout);
    }

    /** Waits until every node answers on its admin port. */
    public void awaitUp(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        for (int id : ids()) {
            while (status(id).isEmpty()) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("node " + id + " did not come up; see " + baseDir.resolve("node-" + id + ".log"));
                }
                Thread.sleep(20);
            }
        }
    }

    public Path baseDir() {
        return baseDir;
    }

    @Override
    public void close() {
        for (int id : new ArrayList<>(processes.keySet())) {
            kill(id);
        }
        proxies.values().forEach(LinkProxy::close);
    }

    private static long link(int from, int to) {
        return ((long) from << 32) | to;
    }

    /**
     * A port that is free now, chosen below the OS ephemeral range (Linux 32768+, Windows 49152+).
     * Asking the OS for port 0 and closing it races with every later ephemeral bind and outgoing
     * connection, including this cluster's own proxies, and occasionally a node then fails to bind.
     */
    private int freePort() throws IOException {
        for (int attempt = 0; attempt < 1_000; attempt++) {
            int port = 20_000 + ThreadLocalRandom.current().nextInt(12_000);
            if (!usedPorts.add(port)) {
                continue;
            }
            try (ServerSocket s = new ServerSocket(port, 50, InetAddress.getLoopbackAddress())) {
                return s.getLocalPort();
            } catch (IOException taken) {
                // In use or reserved; try another.
            }
        }
        throw new IOException("no free port found in 20000-31999");
    }
}
