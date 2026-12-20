package dev.pratham.raftkv.server;

import dev.pratham.raftkv.kv.KvService.ReadMode;
import java.io.IOException;
import java.io.Reader;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Node settings, read from a properties file and/or {@code --key=value} flags (flags win).
 *
 * <pre>
 * node.id=1
 * peers=1@localhost:9001,2@localhost:9002,3@localhost:9003
 * client.port=7001
 * admin.port=8001
 * data.dir=./data/node-1
 * election.timeout.min.ms=150
 * election.timeout.max.ms=300
 * heartbeat.ms=50
 * fsync=always
 * read.mode=log
 * </pre>
 *
 * The {@code peers} entry for this node's own id is the address its peer port binds to.
 */
public record NodeConfig(
        int nodeId,
        Map<Integer, InetSocketAddress> peers,
        int clientPort,
        int adminPort,
        Path dataDir,
        int electionTimeoutMinMs,
        int electionTimeoutMaxMs,
        int heartbeatMs,
        boolean fsync,
        ReadMode readMode) {

    public static NodeConfig fromArgs(String[] args) throws IOException {
        Properties props = new Properties();
        List<String> flags = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--config") && i + 1 < args.length) {
                try (Reader reader = Files.newBufferedReader(Path.of(args[++i]))) {
                    props.load(reader);
                }
            } else if (args[i].startsWith("--") && args[i].contains("=")) {
                flags.add(args[i].substring(2));
            } else {
                throw new IllegalArgumentException("unrecognized argument: " + args[i]);
            }
        }
        for (String flag : flags) {
            int eq = flag.indexOf('=');
            props.setProperty(flag.substring(0, eq), flag.substring(eq + 1));
        }
        return fromProperties(props);
    }

    public static NodeConfig fromProperties(Properties p) {
        int id = Integer.parseInt(required(p, "node.id"));
        Map<Integer, InetSocketAddress> peers = parsePeers(required(p, "peers"));
        if (!peers.containsKey(id)) {
            throw new IllegalArgumentException("peers does not list node " + id);
        }
        if (peers.size() % 2 == 0) {
            throw new IllegalArgumentException("cluster size should be odd, got " + peers.size());
        }
        String fsync = p.getProperty("fsync", "always");
        if (!fsync.equals("always") && !fsync.equals("never")) {
            throw new IllegalArgumentException("fsync must be always or never");
        }
        ReadMode readMode = switch (p.getProperty("read.mode", "log")) {
            case "log" -> ReadMode.LOG;
            case "readindex" -> ReadMode.READ_INDEX;
            default -> throw new IllegalArgumentException("read.mode must be log or readindex");
        };
        return new NodeConfig(
                id,
                peers,
                Integer.parseInt(p.getProperty("client.port", String.valueOf(7000 + id))),
                Integer.parseInt(p.getProperty("admin.port", String.valueOf(8000 + id))),
                Path.of(p.getProperty("data.dir", "./data/node-" + id)),
                Integer.parseInt(p.getProperty("election.timeout.min.ms", "150")),
                Integer.parseInt(p.getProperty("election.timeout.max.ms", "300")),
                Integer.parseInt(p.getProperty("heartbeat.ms", "50")),
                fsync.equals("always"),
                readMode);
    }

    /** Parses {@code 1@host:port,2@host:port,...}. */
    public static Map<Integer, InetSocketAddress> parsePeers(String spec) {
        Map<Integer, InetSocketAddress> peers = new TreeMap<>();
        for (String part : spec.split(",")) {
            String s = part.trim();
            int at = s.indexOf('@');
            int colon = s.lastIndexOf(':');
            if (at < 1 || colon < at) {
                throw new IllegalArgumentException("bad peer '" + s + "', expected id@host:port");
            }
            int peerId = Integer.parseInt(s.substring(0, at));
            String host = s.substring(at + 1, colon);
            int port = Integer.parseInt(s.substring(colon + 1));
            peers.put(peerId, InetSocketAddress.createUnresolved(host, port));
        }
        return peers;
    }

    public List<Integer> otherIds() {
        return peers.keySet().stream().filter(i -> i != nodeId).toList();
    }

    private static String required(Properties p, String key) {
        String v = p.getProperty(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("missing required setting " + key);
        }
        return v.trim();
    }
}
