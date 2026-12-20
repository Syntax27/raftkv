package dev.pratham.raftkv.kv;

import dev.pratham.raftkv.raft.LogEntry;
import dev.pratham.raftkv.raft.StateMachine;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Sorted in-memory map plus a per-client de-duplication table.
 *
 * <p>A client that times out cannot tell whether its PUT was applied, so it retries with the same
 * sequence number. The de-dup table remembers each client's last sequence number and the result
 * it produced, and answers a retry from the cache instead of applying it again. The table is part
 * of the replicated state, so every replica makes the same decision.
 */
public final class KvStateMachine implements StateMachine {

    private record Session(long lastSeq, byte[] lastResult) {}

    private final TreeMap<String, byte[]> data = new TreeMap<>();
    private final Map<Long, Session> sessions = new HashMap<>();

    @Override
    public byte[] apply(LogEntry entry) {
        Command command = KvCodec.decodeCommand(entry.command());
        Session session = sessions.get(command.clientId());
        if (session != null && command.seq() <= session.lastSeq()) {
            return session.lastResult();
        }
        byte[] result = KvCodec.encodeResponse(execute(command));
        sessions.put(command.clientId(), new Session(command.seq(), result));
        return result;
    }

    /** Executes a read against current state without touching the de-dup table (ReadIndex path). */
    public byte[] query(Command command) {
        if (!command.isRead()) {
            throw new IllegalArgumentException("not a read: " + command);
        }
        return KvCodec.encodeResponse(execute(command));
    }

    private Response execute(Command command) {
        return switch (command) {
            case Command.Put p -> {
                data.put(p.key(), p.value());
                yield new Response.Ok(null);
            }
            case Command.Delete d -> {
                data.remove(d.key());
                yield new Response.Ok(null);
            }
            case Command.Get g -> {
                byte[] value = data.get(g.key());
                yield value == null ? new Response.NotFound() : new Response.Ok(value);
            }
            case Command.Scan s -> new Response.Range(scan(s));
        };
    }

    private List<Response.KeyValue> scan(Command.Scan s) {
        SortedMap<String, byte[]> range = s.endKey().isEmpty() ? data.tailMap(s.startKey()) : data.subMap(s.startKey(), s.endKey());
        List<Response.KeyValue> out = new ArrayList<>();
        for (Map.Entry<String, byte[]> e : range.entrySet()) {
            if (out.size() >= s.limit()) {
                break;
            }
            out.add(new Response.KeyValue(e.getKey(), e.getValue()));
        }
        return out;
    }

    public Optional<byte[]> get(String key) {
        return Optional.ofNullable(data.get(key));
    }

    public int size() {
        return data.size();
    }
}
