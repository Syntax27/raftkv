package dev.pratham.raftkv.storage;

import dev.pratham.raftkv.raft.storage.MetaStore;
import dev.pratham.raftkv.raft.storage.PersistentState;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

/**
 * Stores currentTerm and votedFor in {@code meta.bin}:
 *
 * <pre>magic int32 | version int16 | currentTerm int64 | votedFor int32 | crc32c int32</pre>
 *
 * <p>Updates write a temp file, fsync it, rename it over the old file and fsync the directory, so
 * a crash at any point leaves either the old or the new value, never a mix.
 */
public final class FileMetaStore implements MetaStore {

    static final int MAGIC = 0x52414654; // "RAFT"
    static final short VERSION = 1;
    static final int SIZE = 4 + 2 + 8 + 4 + 4;

    private final Path dir;
    private final Path file;
    private final Path tmp;

    public FileMetaStore(Path dir) {
        this.dir = dir;
        this.file = dir.resolve("meta.bin");
        this.tmp = dir.resolve("meta.bin.tmp");
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public PersistentState load() {
        if (!Files.exists(file)) {
            return PersistentState.INITIAL;
        }
        try {
            ByteBuffer buf = ByteBuffer.wrap(Files.readAllBytes(file));
            if (buf.remaining() != SIZE) {
                throw new IllegalStateException(file + ": expected " + SIZE + " bytes, found " + buf.remaining());
            }
            int magic = buf.getInt();
            short version = buf.getShort();
            long term = buf.getLong();
            int votedFor = buf.getInt();
            int crc = buf.getInt();
            if (magic != MAGIC || version != VERSION || crc != crc(buf.array(), SIZE - 4)) {
                // The file is only ever replaced by rename, so this is real corruption, not a torn
                // write. Refusing to start is safer than forgetting a vote.
                throw new IllegalStateException(file + " is corrupt");
            }
            return new PersistentState(term, votedFor);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void save(PersistentState state) {
        ByteBuffer buf = ByteBuffer.allocate(SIZE);
        buf.putInt(MAGIC).putShort(VERSION).putLong(state.currentTerm()).putInt(state.votedFor());
        buf.putInt(crc(buf.array(), SIZE - 4));
        buf.flip();
        try {
            try (FileChannel channel = FileChannel.open(tmp,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                while (buf.hasRemaining()) {
                    channel.write(buf);
                }
                channel.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            Directories.fsync(dir);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to persist " + file, e);
        }
    }

    private static int crc(byte[] bytes, int length) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, length);
        return (int) crc.getValue();
    }
}
