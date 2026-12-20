package dev.pratham.raftkv.harness.sim;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.Response;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

/** Blocking-style helpers for scripting a {@link SimCluster} from a test. */
final class SimDriver {

    final SimCluster cluster;
    private final long clientId;
    private long seq;
    private int target = 1;

    SimDriver(SimCluster cluster) {
        this.cluster = cluster;
        this.clientId = cluster.random().nextLong();
    }

    int awaitLeader(long maxMs) {
        if (!cluster.runUntil(() -> cluster.leader().isPresent(), maxMs)) {
            throw new AssertionError("no leader after " + maxMs + " ms (t=" + cluster.now() + ")");
        }
        return cluster.leader().orElseThrow();
    }

    /** One request to one node; null if no reply arrives in time. */
    Response request(int node, Command command, long maxMs) {
        Response[] reply = {null};
        cluster.clientRequest(node, command, r -> reply[0] = r);
        cluster.runUntil(() -> reply[0] != null, maxMs);
        return reply[0];
    }

    /** Puts with KvClient-style retries; returns true once acknowledged. */
    boolean put(String key, String value, long maxMs) {
        Command c = new Command.Put(clientId, ++seq, key, value.getBytes(StandardCharsets.UTF_8));
        return retry(c, maxMs) instanceof Response.Ok;
    }

    Optional<String> get(String key, long maxMs) {
        Response r = retry(new Command.Get(clientId, ++seq, key), maxMs);
        return switch (r) {
            case Response.Ok ok -> Optional.of(new String(ok.value(), StandardCharsets.UTF_8));
            case Response.NotFound nf -> Optional.empty();
            default -> throw new AssertionError("read of " + key + " failed: " + r);
        };
    }

    private Response retry(Command c, long maxMs) {
        long deadline = cluster.now() + maxMs;
        Response last = null;
        while (cluster.now() < deadline) {
            Response r = request(target, c, Math.min(500, deadline - cluster.now()));
            last = r;
            if (r instanceof Response.Ok || r instanceof Response.NotFound) {
                return r;
            }
            if (r instanceof Response.NotLeader nl && nl.leaderHint() > 0 && nl.leaderHint() != target) {
                target = nl.leaderHint();
            } else {
                target = target % cluster.ids().size() + 1;
                cluster.run(20);
            }
        }
        return last == null ? new Response.Timeout() : last;
    }
}
