package dev.pratham.raftkv.net;

import dev.pratham.raftkv.raft.LogEntry;
import dev.pratham.raftkv.raft.message.AppendEntries;
import dev.pratham.raftkv.raft.message.AppendEntriesReply;
import dev.pratham.raftkv.raft.message.Envelope;
import dev.pratham.raftkv.raft.message.RaftMessage;
import dev.pratham.raftkv.raft.message.RequestVote;
import dev.pratham.raftkv.raft.message.RequestVoteReply;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Peer-to-peer encoding of Raft messages. Every payload starts with
 * {@code fromNodeId int32 | rpcId int64}; the receiver is implied by the connection.
 */
public final class Codec {

    static final byte REQUEST_VOTE = 0x21;
    static final byte REQUEST_VOTE_REPLY = 0x22;
    static final byte APPEND_ENTRIES = 0x23;
    static final byte APPEND_ENTRIES_REPLY = 0x24;

    private Codec() {}

    public static Frame encode(Envelope envelope) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64);
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(envelope.from());
            out.writeLong(envelope.rpcId());
            byte type = switch (envelope.message()) {
                case RequestVote m -> {
                    out.writeLong(m.term());
                    out.writeInt(m.candidateId());
                    out.writeLong(m.lastLogIndex());
                    out.writeLong(m.lastLogTerm());
                    yield REQUEST_VOTE;
                }
                case RequestVoteReply m -> {
                    out.writeLong(m.term());
                    out.writeBoolean(m.voteGranted());
                    yield REQUEST_VOTE_REPLY;
                }
                case AppendEntries m -> {
                    out.writeLong(m.term());
                    out.writeInt(m.leaderId());
                    out.writeLong(m.prevLogIndex());
                    out.writeLong(m.prevLogTerm());
                    out.writeLong(m.leaderCommit());
                    out.writeInt(m.entries().size());
                    for (LogEntry e : m.entries()) {
                        out.writeLong(e.term());
                        out.writeLong(e.index());
                        out.writeInt(e.command().length);
                        out.write(e.command());
                    }
                    yield APPEND_ENTRIES;
                }
                case AppendEntriesReply m -> {
                    out.writeLong(m.term());
                    out.writeBoolean(m.success());
                    out.writeLong(m.matchIndex());
                    out.writeLong(m.conflictTerm());
                    out.writeLong(m.conflictIndex());
                    yield APPEND_ENTRIES_REPLY;
                }
            };
            out.flush();
            return new Frame(type, bytes.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static Envelope decode(Frame frame, int to) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(frame.payload()));
        int from = in.readInt();
        long rpcId = in.readLong();
        RaftMessage message = switch (frame.type()) {
            case REQUEST_VOTE -> new RequestVote(in.readLong(), in.readInt(), in.readLong(), in.readLong());
            case REQUEST_VOTE_REPLY -> new RequestVoteReply(in.readLong(), in.readBoolean());
            case APPEND_ENTRIES -> {
                long term = in.readLong();
                int leaderId = in.readInt();
                long prevLogIndex = in.readLong();
                long prevLogTerm = in.readLong();
                long leaderCommit = in.readLong();
                int count = in.readInt();
                if (count < 0 || count > Frame.MAX_BYTES) {
                    throw new IOException("bad entry count " + count);
                }
                List<LogEntry> entries = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    long entryTerm = in.readLong();
                    long index = in.readLong();
                    int length = in.readInt();
                    if (length < 1 || length > in.available()) {
                        throw new IOException("bad command length " + length);
                    }
                    byte[] command = new byte[length];
                    in.readFully(command);
                    entries.add(new LogEntry(entryTerm, index, command));
                }
                yield new AppendEntries(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit);
            }
            case APPEND_ENTRIES_REPLY -> new AppendEntriesReply(
                    in.readLong(), in.readBoolean(), in.readLong(), in.readLong(), in.readLong());
            default -> throw new IOException("unknown peer message type " + frame.type());
        };
        if (in.available() != 0) {
            throw new IOException(in.available() + " trailing bytes in message type " + frame.type());
        }
        return new Envelope(from, to, rpcId, message);
    }
}
