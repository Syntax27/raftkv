package dev.pratham.raftkv.harness.process;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * TCP forwarder for one direction of one peer link (node a's connection to node b). Cutting the
 * link closes live connections and refuses new ones, which looks to both nodes exactly like a
 * network partition, without root or iptables.
 */
final class LinkProxy implements AutoCloseable {

    private final ServerSocket server;
    private final InetSocketAddress target;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private volatile boolean cut;
    private volatile boolean closed;

    LinkProxy(InetSocketAddress target) throws IOException {
        this.target = target;
        this.server = new ServerSocket(0);
        Thread.ofVirtual().name("proxy-accept").start(this::acceptLoop);
    }

    int port() {
        return server.getLocalPort();
    }

    void cut() {
        cut = true;
        sockets.forEach(LinkProxy::closeQuietly);
        sockets.clear();
    }

    void restore() {
        cut = false;
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket inbound = server.accept();
                if (cut) {
                    closeQuietly(inbound);
                    continue;
                }
                Thread.ofVirtual().start(() -> bridge(inbound));
            } catch (IOException e) {
                // closed
            }
        }
    }

    private void bridge(Socket inbound) {
        Socket outbound = new Socket();
        try {
            outbound.setTcpNoDelay(true);
            inbound.setTcpNoDelay(true);
            outbound.connect(target, 500);
        } catch (IOException e) {
            closeQuietly(inbound);
            closeQuietly(outbound);
            return;
        }
        sockets.add(inbound);
        sockets.add(outbound);
        Thread.ofVirtual().start(() -> pump(inbound, outbound));
        pump(outbound, inbound);
    }

    private void pump(Socket from, Socket to) {
        byte[] buf = new byte[64 * 1024];
        try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
            int n;
            while ((n = in.read(buf)) >= 0) {
                if (cut) {
                    break;
                }
                out.write(buf, 0, n);
                out.flush();
            }
        } catch (IOException e) {
            // one side went away
        } finally {
            closeQuietly(from);
            closeQuietly(to);
            sockets.remove(from);
            sockets.remove(to);
        }
    }

    @Override
    public void close() {
        closed = true;
        closeQuietly(server);
        cut();
    }

    private static void closeQuietly(AutoCloseable c) {
        try {
            c.close();
        } catch (Exception ignored) {
            // best effort
        }
    }
}
