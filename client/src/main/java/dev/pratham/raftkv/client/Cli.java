package dev.pratham.raftkv.client;

import dev.pratham.raftkv.kv.Response;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * <pre>
 * raftkv [--cluster host:port,...] put &lt;key&gt; &lt;value&gt;
 * raftkv [--cluster host:port,...] get &lt;key&gt;
 * raftkv [--cluster host:port,...] delete &lt;key&gt;
 * raftkv [--cluster host:port,...] scan &lt;start&gt; [end] [limit]
 * raftkv [--admin host:port,...]   status
 * </pre>
 */
public final class Cli {

    private static final String DEFAULT_CLUSTER = "localhost:7001,localhost:7002,localhost:7003";
    private static final String DEFAULT_ADMIN = "localhost:8001,localhost:8002,localhost:8003";

    private Cli() {}

    public static void main(String[] argv) {
        List<String> args = new ArrayList<>(Arrays.asList(argv));
        String cluster = option(args, "--cluster", DEFAULT_CLUSTER);
        String admin = option(args, "--admin", DEFAULT_ADMIN);
        if (args.isEmpty()) {
            usage();
        }
        try {
            int code = run(args, cluster, admin);
            System.exit(code);
        } catch (IndeterminateException e) {
            System.err.println("unknown outcome: " + e.getMessage());
            System.exit(3);
        } catch (KvException | IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(1);
        }
    }

    private static int run(List<String> args, String cluster, String admin) {
        String cmd = args.getFirst();
        if (cmd.equals("status")) {
            return status(admin);
        }
        try (KvClient kv = KvClient.connect(List.of(cluster.split(",")))) {
            switch (cmd) {
                case "put" -> {
                    need(args, 3);
                    kv.put(args.get(1), args.get(2).getBytes(StandardCharsets.UTF_8));
                    System.out.println("OK");
                }
                case "get" -> {
                    need(args, 2);
                    Optional<byte[]> v = kv.get(args.get(1));
                    if (v.isEmpty()) {
                        System.out.println("(not found)");
                        return 4;
                    }
                    System.out.println(new String(v.get(), StandardCharsets.UTF_8));
                }
                case "delete" -> {
                    need(args, 2);
                    kv.delete(args.get(1));
                    System.out.println("OK");
                }
                case "scan" -> {
                    need(args, 2);
                    String end = args.size() > 2 ? args.get(2) : "";
                    int limit = args.size() > 3 ? Integer.parseInt(args.get(3)) : 100;
                    for (Response.KeyValue e : kv.scan(args.get(1), end, limit)) {
                        System.out.println(e.key() + "\t" + new String(e.value(), StandardCharsets.UTF_8));
                    }
                }
                default -> usage();
            }
        }
        return 0;
    }

    private static int status(String admin) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();
        for (String address : admin.split(",")) {
            String line;
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create("http://" + address + "/status"))
                        .timeout(Duration.ofSeconds(1)).build();
                line = http.send(req, HttpResponse.BodyHandlers.ofString()).body().trim();
            } catch (IOException e) {
                line = "unreachable";
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return 1;
            }
            System.out.println(address + "  " + line);
        }
        return 0;
    }

    private static String option(List<String> args, String name, String fallback) {
        int i = args.indexOf(name);
        if (i < 0) {
            return fallback;
        }
        if (i + 1 >= args.size()) {
            usage();
        }
        String value = args.get(i + 1);
        args.remove(i + 1);
        args.remove(i);
        return value;
    }

    private static void need(List<String> args, int n) {
        if (args.size() < n) {
            usage();
        }
    }

    private static void usage() {
        System.err.println("""
                usage: raftkv [--cluster host:port,...] put <key> <value>
                       raftkv [--cluster host:port,...] get <key>
                       raftkv [--cluster host:port,...] delete <key>
                       raftkv [--cluster host:port,...] scan <start> [end] [limit]
                       raftkv [--admin host:port,...] status""");
        System.exit(2);
    }
}
