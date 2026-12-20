package dev.pratham.raftkv.server;

import dev.pratham.raftkv.kv.KvService;
import dev.pratham.raftkv.kv.KvStateMachine;
import dev.pratham.raftkv.net.ClientServer;
import dev.pratham.raftkv.net.TcpTransport;
import dev.pratham.raftkv.raft.Clock;
import dev.pratham.raftkv.raft.RaftConfig;
import dev.pratham.raftkv.raft.RaftLoop;
import dev.pratham.raftkv.raft.RaftNode;
import dev.pratham.raftkv.storage.FileMetaStore;
import dev.pratham.raftkv.storage.FileRaftLog;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Wires storage, the Raft loop, the peer transport and the client/admin servers for one node. */
public final class RaftServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RaftServer.class);
    private static final long TICK_MS = 5;
    private static final Duration CLIENT_REQUEST_TIMEOUT = Duration.ofSeconds(2);

    private final FileRaftLog raftLog;
    private final FileMetaStore metaStore;
    private final RaftLoop loop;
    private final TcpTransport transport;
    private final ClientServer clientServer;
    private final AdminServer adminServer;
    private final CountDownLatch stopped = new CountDownLatch(1);

    private RaftServer(NodeConfig config) throws IOException {
        raftLog = FileRaftLog.open(config.dataDir().resolve("log"), config.fsync());
        metaStore = new FileMetaStore(config.dataDir());

        RaftConfig raftConfig = RaftConfig.of(config.nodeId(), config.otherIds())
                .withElectionTimeout(config.electionTimeoutMinMs(), config.electionTimeoutMaxMs())
                .withHeartbeat(config.heartbeatMs());
        KvStateMachine stateMachine = new KvStateMachine();

        Map<Integer, InetSocketAddress> others = new HashMap<>();
        for (int id : config.otherIds()) {
            InetSocketAddress a = config.peers().get(id);
            others.put(id, new InetSocketAddress(a.getHostString(), a.getPort()));
        }
        InetSocketAddress self = config.peers().get(config.nodeId());
        LoopHolder holder = new LoopHolder();
        transport = new TcpTransport(config.nodeId(), new InetSocketAddress(self.getPort()), others,
                envelope -> holder.loop.deliver(envelope));

        RaftNode node = new RaftNode(raftConfig, raftLog, metaStore, stateMachine, transport,
                Clock.system(), new Random(new SecureRandom().nextLong()));
        loop = new RaftLoop(node, TICK_MS, failure -> {
            log.error("fatal error in node {}, halting", config.nodeId(), failure);
            Runtime.getRuntime().halt(1);
        });
        holder.loop = loop;

        KvService service = new KvService(node, stateMachine, config.readMode());
        clientServer = new ClientServer(new InetSocketAddress(config.clientPort()), loop, service, CLIENT_REQUEST_TIMEOUT);
        adminServer = config.adminPort() > 0 ? new AdminServer(config.adminPort(), loop::status) : null;
    }

    /** The transport is created before the loop it delivers to. */
    private static final class LoopHolder {
        volatile RaftLoop loop;
    }

    public static RaftServer start(NodeConfig config) throws IOException {
        RaftServer server = new RaftServer(config);
        // Lets scripts find the JVM itself rather than a launcher shell.
        Files.writeString(config.dataDir().resolve("server.pid"), ProcessHandle.current().pid() + "\n");
        server.loop.start();
        server.transport.start();
        server.clientServer.start();
        if (server.adminServer != null) {
            server.adminServer.start();
        }
        log.info("node={} up: peer port {}, client port {}, admin port {}, data {}, fsync={}, reads={}",
                config.nodeId(), config.peers().get(config.nodeId()).getPort(), config.clientPort(),
                config.adminPort(), config.dataDir(), config.fsync() ? "always" : "never", config.readMode());
        return server;
    }

    public void awaitTermination() throws InterruptedException {
        stopped.await();
    }

    @Override
    public void close() {
        if (adminServer != null) {
            adminServer.close();
        }
        clientServer.close();
        transport.close();
        loop.close();
        raftLog.close();
        metaStore.close();
        stopped.countDown();
    }
}
