package dev.pratham.raftkv.server;

/**
 * Starts one node.
 *
 * <pre>raftkv-server --config node.properties [--key=value ...]</pre>
 */
public final class Main {

    private Main() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: raftkv-server --config <file> [--key=value ...]");
            System.exit(2);
        }
        NodeConfig config = NodeConfig.fromArgs(args);
        RaftServer server = RaftServer.start(config);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "shutdown"));
        server.awaitTermination();
    }
}
