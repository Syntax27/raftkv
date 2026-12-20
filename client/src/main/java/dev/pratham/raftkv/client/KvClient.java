package dev.pratham.raftkv.client;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.Response;
import dev.pratham.raftkv.net.ClientCodec;
import dev.pratham.raftkv.net.Frame;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Blocking client. Not thread-safe; use one per thread.
 *
 * <p>The client remembers the last leader it talked to, follows {@code NOT_LEADER} hints, and on
 * a timeout or connection error retries on the next node with the <em>same</em> sequence number,
 * so a write is applied at most once no matter how many times it is resent.
 *
 * <p>Node ids are positional: the first address is node 1, the second node 2, and so on.
 */
public final class KvClient implements AutoCloseable {

    private static final long MIN_BACKOFF_MS = 5;
    private static final long MAX_BACKOFF_MS = 50;
    /**
     * After a node fails to answer at the TCP level, ignore leader hints pointing at it for this long.
     * Followers keep naming a crashed leader until their election timer fires, and connecting to a
     * dead port can take the whole request timeout (Windows retries refused SYNs for about 2 s).
     */
    private static final long AVOID_UNREACHABLE_MS = 1_000;

    private final List<InetSocketAddress> nodes;
    private final long clientId;
    private final Duration requestTimeout;
    private final Duration operationTimeout;
    private long seq;
    private int target;
    private final long[] unreachableUntil;

    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;
    private int connectedTo = -1;

    private KvClient(List<InetSocketAddress> nodes, Duration requestTimeout, Duration operationTimeout) {
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("no nodes");
        }
        this.nodes = List.copyOf(nodes);
        this.clientId = ThreadLocalRandom.current().nextLong();
        this.requestTimeout = requestTimeout;
        this.operationTimeout = operationTimeout;
        this.target = ThreadLocalRandom.current().nextInt(nodes.size());
        this.unreachableUntil = new long[nodes.size()];
    }

    public static KvClient connect(List<String> addresses) {
        return connect(addresses, Duration.ofSeconds(2), Duration.ofSeconds(10));
    }

    public static KvClient connect(List<String> addresses, Duration requestTimeout, Duration operationTimeout) {
        List<InetSocketAddress> nodes = new ArrayList<>();
        for (String a : addresses) {
            int colon = a.lastIndexOf(':');
            nodes.add(new InetSocketAddress(a.substring(0, colon), Integer.parseInt(a.substring(colon + 1))));
        }
        return new KvClient(nodes, requestTimeout, operationTimeout);
    }

    public void put(String key, byte[] value) {
        expectOk(execute(new Command.Put(clientId, ++seq, key, value)));
    }

    public Optional<byte[]> get(String key) {
        Response r = execute(new Command.Get(clientId, ++seq, key));
        return switch (r) {
            case Response.Ok ok -> Optional.of(ok.value());
            case Response.NotFound nf -> Optional.empty();
            default -> throw unexpected(r);
        };
    }

    public void delete(String key) {
        expectOk(execute(new Command.Delete(clientId, ++seq, key)));
    }

    /** Up to {@code limit} pairs with {@code startKey <= key < endKey} (empty endKey: no bound). */
    public List<Response.KeyValue> scan(String startKey, String endKey, int limit) {
        Response r = execute(new Command.Scan(clientId, ++seq, startKey, endKey, limit));
        if (r instanceof Response.Range range) {
            return range.entries();
        }
        throw unexpected(r);
    }

    public long clientId() {
        return clientId;
    }

    /** Node id (1-based) of the node the next request goes to. */
    public int currentTarget() {
        return target + 1;
    }

    /** Sends {@code command} until it gets a definite answer or the operation deadline passes. */
    Response execute(Command command) {
        long deadline = System.nanoTime() + operationTimeout.toNanos();
        long backoff = MIN_BACKOFF_MS;
        String lastProblem = "no attempt made";
        while (System.nanoTime() < deadline) {
            Response r;
            try {
                r = roundTrip(command);
            } catch (IOException e) {
                lastProblem = "node " + (target + 1) + ": " + e;
                disconnect();
                unreachableUntil[target] = System.nanoTime() + AVOID_UNREACHABLE_MS * 1_000_000;
                target = nextTarget();
                sleep(backoff);
                backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
                continue;
            }
            switch (r) {
                case Response.NotLeader nl -> {
                    lastProblem = "node " + (target + 1) + " is not the leader";
                    int hint = nl.leaderHint() - 1;
                    if (hint >= 0 && hint < nodes.size() && hint != target && reachable(hint)) {
                        target = hint;
                        continue;
                    }
                    target = nextTarget();
                    sleep(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
                }
                case Response.Timeout t -> {
                    lastProblem = "node " + (target + 1) + " timed out";
                    target = nextTarget();
                    sleep(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
                }
                case Response.Error e -> throw new KvException(e.message());
                default -> {
                    return r;
                }
            }
        }
        throw new IndeterminateException("gave up after " + operationTimeout.toMillis() + " ms: " + lastProblem);
    }

    private boolean reachable(int node) {
        return System.nanoTime() - unreachableUntil[node] >= 0;
    }

    /** The next node after the current one, skipping nodes that recently failed if any other is left. */
    private int nextTarget() {
        for (int i = 1; i <= nodes.size(); i++) {
            int candidate = (target + i) % nodes.size();
            if (reachable(candidate)) {
                return candidate;
            }
        }
        return (target + 1) % nodes.size();
    }

    private Response roundTrip(Command command) throws IOException {
        if (connectedTo != target) {
            disconnect();
            Socket s = new Socket();
            s.setTcpNoDelay(true);
            s.connect(nodes.get(target), (int) requestTimeout.toMillis());
            s.setSoTimeout((int) requestTimeout.toMillis());
            socket = s;
            in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
            connectedTo = target;
        }
        ClientCodec.encodeRequest(command).writeTo(out);
        out.flush();
        return ClientCodec.decodeResponse(Frame.readFrom(in));
    }

    private void disconnect() {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Already broken.
            }
        }
        socket = null;
        connectedTo = -1;
    }

    private static void expectOk(Response r) {
        if (!(r instanceof Response.Ok)) {
            throw unexpected(r);
        }
    }

    private static KvException unexpected(Response r) {
        return new KvException("unexpected response " + r);
    }

    private static void sleep(long baseMs) {
        try {
            Thread.sleep(baseMs + ThreadLocalRandom.current().nextLong(baseMs + 1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IndeterminateException("interrupted");
        }
    }

    @Override
    public void close() {
        disconnect();
    }
}
