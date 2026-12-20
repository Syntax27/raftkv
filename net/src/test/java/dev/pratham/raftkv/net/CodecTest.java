package dev.pratham.raftkv.net;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.pratham.raftkv.kv.Command;
import dev.pratham.raftkv.kv.Response;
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
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class CodecTest {

    private static Frame throughStream(Frame frame) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        frame.writeTo(new DataOutputStream(bytes));
        return Frame.readFrom(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    private static RaftMessage roundTrip(RaftMessage m) throws IOException {
        Envelope in = new Envelope(3, 1, 42, m);
        Envelope out = Codec.decode(throughStream(Codec.encode(in)), 1);
        assertThat(out.from()).isEqualTo(3);
        assertThat(out.to()).isEqualTo(1);
        assertThat(out.rpcId()).isEqualTo(42);
        return out.message();
    }

    @Test
    void everyRaftMessageRoundTrips() throws IOException {
        List<RaftMessage> messages = List.of(
                new RequestVote(5, 3, 100, 4),
                new RequestVoteReply(5, true),
                new AppendEntries(6, 2, 9, 5, List.of(
                        new LogEntry(6, 10, new byte[] {1, 2, 3}),
                        LogEntry.noop(6, 11)), 8),
                new AppendEntries(6, 2, 0, 0, List.of(), 0),
                AppendEntriesReply.success(6, 11),
                AppendEntriesReply.conflict(7, 4, 17));
        for (RaftMessage m : messages) {
            assertThat(roundTrip(m)).isEqualTo(m);
        }
    }

    @Test
    void everyClientRequestRoundTrips() throws IOException {
        Command.Put put = new Command.Put(1L << 40, 7, "user:42", "pratham".getBytes(StandardCharsets.UTF_8));
        Command.Put decodedPut = (Command.Put) ClientCodec.decodeRequest(throughStream(ClientCodec.encodeRequest(put)));
        assertThat(decodedPut.key()).isEqualTo(put.key());
        assertThat(decodedPut.value()).isEqualTo(put.value());
        assertThat(decodedPut.clientId()).isEqualTo(put.clientId());

        for (Command c : List.of(new Command.Get(-5, 8, "k"), new Command.Delete(9, 1, "ключ"), new Command.Scan(1, 2, "a", "", 50))) {
            assertThat(ClientCodec.decodeRequest(throughStream(ClientCodec.encodeRequest(c)))).isEqualTo(c);
        }
    }

    @Test
    void everyResponseRoundTrips() throws IOException {
        List<Response> responses = List.of(
                new Response.NotFound(),
                new Response.NotLeader(2),
                new Response.NotLeader(-1),
                new Response.Timeout(),
                new Response.Error("key larger than 1024 bytes"));
        for (Response r : responses) {
            assertThat(ClientCodec.decodeResponse(throughStream(ClientCodec.encodeResponse(r)))).isEqualTo(r);
        }
        Response.Ok absent = (Response.Ok) ClientCodec.decodeResponse(throughStream(ClientCodec.encodeResponse(new Response.Ok(null))));
        assertThat(absent.value()).isNull();
        Response.Range range = (Response.Range) ClientCodec.decodeResponse(throughStream(ClientCodec.encodeResponse(
                new Response.Range(List.of(new Response.KeyValue("a", new byte[] {9}))))));
        assertThat(range.entries().getFirst().key()).isEqualTo("a");
        assertThat(range.entries().getFirst().value()).containsExactly(9);
    }

    @Test
    void oversizedFrameIsRejectedBeforeAllocating() {
        byte[] header = {0x7f, 0, 0, 0, 0x01};
        assertThatThrownBy(() -> Frame.readFrom(new DataInputStream(new ByteArrayInputStream(header))))
                .isInstanceOf(Frame.FrameTooLargeException.class);
    }

    @Test
    void truncatedOrUnknownMessagesAreRejected() {
        Frame valid = Codec.encode(new Envelope(1, 2, 0, new RequestVoteReply(1, true)));
        Frame truncated = new Frame(valid.type(), java.util.Arrays.copyOf(valid.payload(), valid.payload().length - 1));
        assertThatThrownBy(() -> Codec.decode(truncated, 2)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> Codec.decode(new Frame((byte) 0x55, valid.payload()), 2)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> ClientCodec.decodeRequest(new Frame((byte) 0x09, new byte[0]))).isInstanceOf(IOException.class);
    }
}
