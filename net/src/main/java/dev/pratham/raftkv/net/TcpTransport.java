package dev.pratham.raftkv.net;

import dev.pratham.raftkv.raft.Transport;
import dev.pratham.raftkv.raft.message.Envelope;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Raft messages over plain TCP. Each node opens one outbound connection per peer and only writes
 * to it; replies come back on the peer's own outbound connection. Every connection is serviced by
 * a virtual thread doing blocking I/O, which keeps the code straight-line.
 *
 * <p>Sending never blocks the Raft thread: messages go into a bounded per-peer queue and are
 * dropped if the peer is unreachable or the queue is full. Raft retries everything that matters
 * on the next heartbeat.
 */
public final class TcpTransport implements Transport, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TcpTransport.class);
    private static final int QUEUE_CAPACITY = 4096;
    private static final int CONNECT_TIMEOUT_MS = 100;
    private static final long RECONNECT_BACKOFF_MS = 50;

    private final int selfId;
    private final Consumer<Envelope> inbound;
    private final ServerSocket server;
    private final Map<Integer, PeerLink> links = new TreeMap<>();
    private final Set<Socket> accepted = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    /**
     * @param peers address of every other node, by id
     * @param inbound receives decoded messages; called from I/O threads
     */
    public TcpTransport(int selfId, InetSocketAddress bindAddress, Map<Integer, InetSocketAddress> peers,
            Consumer<Envelope> inbound) throws IOException {
        this.selfId = selfId;
        this.inbound = inbound;
        this.server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(bindAddress);
        peers.forEach((id, address) -> links.put(id, new PeerLink(id, address)));
    }

    public void start() {
        Thread.ofVirtual().name("peer-accept-" + selfId).start(this::acceptLoop);
        links.values().forEach(link -> Thread.ofVirtual().name("peer-send-" + selfId + "-" + link.peerId).start(link::run));
    }

    @Override
    public void send(Envelope envelope) {
        PeerLink link = links.get(envelope.to());
        if (link != null && !link.queue.offer(envelope)) {
            log.debug("node={} dropping message to {}: queue full", selfId, envelope.to());
        }
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // Shutting down.
        }
        links.values().forEach(PeerLink::close);
        accepted.forEach(TcpTransport::closeQuietly);
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = server.accept();
                socket.setTcpNoDelay(true);
                accepted.add(socket);
                Thread.ofVirtual().name("peer-recv-" + selfId).start(() -> readLoop(socket));
            } catch (IOException e) {
                if (!closed) {
                    log.warn("node={} accept failed", selfId, e);
                }
            }
        }
    }

    private void readLoop(Socket socket) {
        try (socket; DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024))) {
            while (!closed) {
                inbound.accept(Codec.decode(Frame.readFrom(in), selfId));
            }
        } catch (EOFException | SocketException e) {
            // Peer went away; it will reconnect.
        } catch (IOException e) {
            log.warn("node={} dropping peer connection {}: {}", selfId, socket.getRemoteSocketAddress(), e.getMessage());
        } finally {
            accepted.remove(socket);
        }
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best effort.
        }
    }

    private final class PeerLink {
        final int peerId;
        final InetSocketAddress address;
        final BlockingQueue<Envelope> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        volatile Socket socket;

        PeerLink(int peerId, InetSocketAddress address) {
            this.peerId = peerId;
            this.address = address;
        }

        void run() {
            DataOutputStream out = null;
            while (!closed) {
                try {
                    Envelope first = queue.take();
                    Socket current = socket;
                    if (current == null || current.isClosed()) {
                        out = null; // the watcher saw the peer close it
                    }
                    if (out == null) {
                        out = connect();
                        if (out == null) {
                            // Unreachable: whatever piled up is stale by the time we reconnect.
                            queue.clear();
                            Thread.sleep(RECONNECT_BACKOFF_MS);
                            continue;
                        }
                    }
                    Codec.encode(first).writeTo(out);
                    Envelope next;
                    while ((next = queue.poll()) != null) {
                        Codec.encode(next).writeTo(out);
                    }
                    out.flush();
                } catch (InterruptedException e) {
                    return;
                } catch (IOException e) {
                    log.debug("node={} lost connection to {}: {}", selfId, peerId, e.getMessage());
                    disconnect();
                    out = null;
                }
            }
        }

        private DataOutputStream connect() {
            Socket s = new Socket();
            try {
                s.setTcpNoDelay(true);
                s.connect(address, CONNECT_TIMEOUT_MS);
                socket = s;
                watch(s);
                log.debug("node={} connected to peer {} at {}", selfId, peerId, address);
                return new DataOutputStream(new BufferedOutputStream(s.getOutputStream(), 64 * 1024));
            } catch (IOException e) {
                closeQuietly(s);
                return null;
            }
        }

        /**
         * The peer never writes on this connection, so a read only returns when it is closed. Without
         * this, a connection to a peer that crashed and restarted looks healthy until the first write
         * after the crash, and that write (often a RequestVote) is silently lost.
         */
        private void watch(Socket s) {
            Thread.ofVirtual().name("peer-watch-" + selfId + "-" + peerId).start(() -> {
                try {
                    while (s.getInputStream().read() >= 0) {
                        // Nothing is expected; keep waiting for EOF.
                    }
                } catch (IOException ignored) {
                    // Reset or closed locally: same outcome.
                }
                closeQuietly(s);
            });
        }

        private void disconnect() {
            Socket s = socket;
            socket = null;
            if (s != null) {
                closeQuietly(s);
            }
        }

        void close() {
            disconnect();
        }
    }
}
