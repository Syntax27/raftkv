package dev.pratham.raftkv.net;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.KvService;
import dev.pratham.raftkv.kv.Response;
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
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Accepts client connections. One virtual thread per connection reads a request, hands it to the
 * Raft loop and blocks on a future until the command is applied (or fails), then writes the reply.
 */
public final class ClientServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ClientServer.class);

    private final ServerSocket server;
    private final Executor raftLoop;
    private final KvService service;
    private final Duration requestTimeout;
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    /**
     * @param raftLoop executor that runs tasks on the node's event loop thread
     */
    public ClientServer(InetSocketAddress bindAddress, Executor raftLoop, KvService service, Duration requestTimeout)
            throws IOException {
        this.raftLoop = raftLoop;
        this.service = service;
        this.requestTimeout = requestTimeout;
        this.server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(bindAddress);
    }

    public void start() {
        Thread.ofVirtual().name("client-accept").start(this::acceptLoop);
    }

    public int port() {
        return server.getLocalPort();
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // Shutting down.
        }
        for (Socket s : connections) {
            try {
                s.close();
            } catch (IOException ignored) {
                // Best effort.
            }
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = server.accept();
                socket.setTcpNoDelay(true);
                connections.add(socket);
                Thread.ofVirtual().name("client-conn").start(() -> serve(socket));
            } catch (IOException e) {
                if (!closed) {
                    log.warn("client accept failed", e);
                }
            }
        }
    }

    private void serve(Socket socket) {
        try (socket;
                DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            while (!closed) {
                Response response;
                try {
                    response = execute(ClientCodec.decodeRequest(Frame.readFrom(in)));
                } catch (Frame.FrameTooLargeException e) {
                    // The stream is out of sync after an oversized frame; answer, then hang up.
                    ClientCodec.encodeResponse(new Response.Error(e.getMessage())).writeTo(out);
                    out.flush();
                    return;
                }
                ClientCodec.encodeResponse(response).writeTo(out);
                out.flush();
            }
        } catch (EOFException | SocketException e) {
            // Client disconnected.
        } catch (IOException e) {
            log.debug("closing client connection {}: {}", socket.getRemoteSocketAddress(), e.getMessage());
        } finally {
            connections.remove(socket);
        }
    }

    private Response execute(Command command) {
        CompletableFuture<Response> result = new CompletableFuture<>();
        raftLoop.execute(() -> service.submit(command, result::complete));
        try {
            return result.get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return new Response.Timeout();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Response.Timeout();
        } catch (ExecutionException e) {
            return new Response.Error(String.valueOf(e.getCause()));
        }
    }
}
