package dev.pratham.raftkv.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.pratham.raftkv.raft.NodeStatus;
import dev.pratham.raftkv.raft.Role;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/** {@code GET /status} (JSON) and {@code GET /metrics} (Prometheus text format). */
final class AdminServer implements AutoCloseable {

    private final HttpServer http;

    AdminServer(int port, Supplier<NodeStatus> status) throws IOException {
        http = HttpServer.create(new InetSocketAddress(port), 0);
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/status", ex -> respond(ex, "application/json", status.get().toJson() + "\n"));
        http.createContext("/metrics", ex -> respond(ex, "text/plain; version=0.0.4", metrics(status.get())));
    }

    void start() {
        http.start();
    }

    @Override
    public void close() {
        http.stop(0);
    }

    private static String metrics(NodeStatus s) {
        String labels = "{node=\"" + s.nodeId() + "\"}";
        return "# TYPE raft_term gauge\nraft_term" + labels + " " + s.term() + "\n"
                + "# TYPE raft_is_leader gauge\nraft_is_leader" + labels + " " + (s.role() == Role.LEADER ? 1 : 0) + "\n"
                + "# TYPE raft_commit_index gauge\nraft_commit_index" + labels + " " + s.commitIndex() + "\n"
                + "# TYPE raft_last_applied gauge\nraft_last_applied" + labels + " " + s.lastApplied() + "\n"
                + "# TYPE raft_log_last_index gauge\nraft_log_last_index" + labels + " " + s.lastLogIndex() + "\n";
    }

    private static void respond(HttpExchange exchange, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
