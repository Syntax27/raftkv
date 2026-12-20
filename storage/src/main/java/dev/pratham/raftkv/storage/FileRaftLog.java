package dev.pratham.raftkv.storage;

import dev.pratham.raftkv.raft.LogEntry;
import dev.pratham.raftkv.raft.storage.RaftLog;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import java.util.zip.CRC32C;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Append-only, segmented log on disk.
 *
 * <p>Each segment file is named after the index of its first entry and holds records of the form
 *
 * <pre>length int32 | crc32c int32 | term int64 | index int64 | command bytes</pre>
 *
 * where {@code length} covers everything after the CRC. Only the term and file offset of each
 * entry are kept in memory, plus a small cache of recent entries, which covers almost every read
 * the leader does.
 *
 * <p>On open, segments are scanned in order and the log is cut at the first record that is
 * incomplete, fails its CRC or has the wrong index. That is what a crash in the middle of an
 * append leaves behind, and dropping it is safe: a record that was not fsynced was never
 * acknowledged to anyone.
 */
public final class FileRaftLog implements RaftLog {

    private static final Logger log = LoggerFactory.getLogger(FileRaftLog.class);

    static final int RECORD_HEADER = 8;
    static final int ENTRY_HEADER = 16;
    static final int MAX_SEGMENT_ENTRIES = 4096;
    static final long MAX_SEGMENT_BYTES = 16L << 20;
    private static final int CACHE_ENTRIES = 8192;
    private static final String SUFFIX = ".seg";

    private static final class Segment {
        final long firstIndex;
        final Path path;
        final FileChannel channel;
        long bytes;

        Segment(long firstIndex, Path path, FileChannel channel, long bytes) {
            this.firstIndex = firstIndex;
            this.path = path;
            this.channel = channel;
            this.bytes = bytes;
        }
    }

    private final Path dir;
    private final boolean fsync;
    private final List<Segment> segments = new ArrayList<>();
    private final Set<Segment> unsynced = Collections.newSetFromMap(new IdentityHashMap<>());
    private boolean directoryChanged;

    // Entry i lives at terms[i - 1] / offsets[i - 1].
    private long[] terms = new long[1024];
    private long[] offsets = new long[1024];
    private int size;

    private final Map<Long, LogEntry> cache = new LinkedHashMap<>(CACHE_ENTRIES * 2, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, LogEntry> eldest) {
            return size() > CACHE_ENTRIES;
        }
    };

    private FileRaftLog(Path dir, boolean fsync) {
        this.dir = dir;
        this.fsync = fsync;
    }

    /**
     * Opens (or creates) the log in {@code dir}, recovering from a torn tail if needed.
     *
     * @param fsync if false, {@link #sync()} does nothing. Only for measuring what durability costs.
     */
    public static FileRaftLog open(Path dir, boolean fsync) {
        FileRaftLog raftLog = new FileRaftLog(dir, fsync);
        try {
            Files.createDirectories(dir);
            raftLog.recover();
        } catch (IOException e) {
            raftLog.close();
            throw new UncheckedIOException("cannot open log in " + dir, e);
        }
        return raftLog;
    }

    // ---------------------------------------------------------------- reads

    @Override
    public long lastIndex() {
        return size;
    }

    @Override
    public long term(long index) {
        if (index == 0) {
            return 0;
        }
        checkIndex(index);
        return terms[(int) index - 1];
    }

    @Override
    public LogEntry get(long index) {
        checkIndex(index);
        LogEntry cached = cache.get(index);
        if (cached != null) {
            return cached;
        }
        try {
            return read(index);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read index " + index, e);
        }
    }

    @Override
    public List<LogEntry> slice(long from, long toExclusive) {
        if (from < 1 || from > toExclusive || toExclusive > size + 1) {
            throw new IndexOutOfBoundsException("[" + from + ", " + toExclusive + ") of " + size);
        }
        List<LogEntry> out = new ArrayList<>((int) (toExclusive - from));
        for (long i = from; i < toExclusive; i++) {
            out.add(get(i));
        }
        return out;
    }

    private LogEntry read(long index) throws IOException {
        Segment segment = segmentFor(index);
        long offset = offsets[(int) index - 1];
        ByteBuffer header = ByteBuffer.allocate(RECORD_HEADER);
        readFully(segment.channel, header, offset);
        int length = header.getInt(0);
        int crc = header.getInt(4);
        ByteBuffer body = ByteBuffer.allocate(length);
        readFully(segment.channel, body, offset + RECORD_HEADER);
        if (crc32c(body.array(), 0, length) != crc) {
            throw new IOException("CRC mismatch reading index " + index + " in " + segment.path);
        }
        return decode(body.array(), 0, length);
    }

    // ---------------------------------------------------------------- writes

    @Override
    public void append(List<LogEntry> entries) {
        if (entries.isEmpty()) {
            return;
        }
        try {
            Segment segment = segments.isEmpty() ? null : segments.getLast();
            ByteBuffer pending = null;
            for (LogEntry e : entries) {
                if (e.index() != size + 1) {
                    throw new IllegalArgumentException("expected index " + (size + 1) + ", got " + e.index());
                }
                byte[] record = encode(e);
                int buffered = pending == null ? 0 : pending.position();
                if (segment == null || needsRoll(segment, buffered + record.length)) {
                    if (pending != null) {
                        writeAt(segment, pending);
                        pending = null;
                    }
                    segment = createSegment(e.index());
                }
                if (pending == null) {
                    pending = ByteBuffer.allocate(Math.max(record.length, 64 * 1024));
                } else if (pending.remaining() < record.length) {
                    writeAt(segment, pending);
                    pending = ByteBuffer.allocate(Math.max(record.length, 64 * 1024));
                }
                addIndex(e.term(), segment.bytes + pending.position());
                pending.put(record);
                cache.put(e.index(), e);
            }
            writeAt(segment, pending);
        } catch (IOException e) {
            throw new UncheckedIOException("append failed", e);
        }
    }

    private boolean needsRoll(Segment segment, int unwrittenBytes) {
        long entriesInSegment = size + 1 - segment.firstIndex;
        return entriesInSegment >= MAX_SEGMENT_ENTRIES || segment.bytes + unwrittenBytes > MAX_SEGMENT_BYTES;
    }

    private void writeAt(Segment segment, ByteBuffer buffer) throws IOException {
        buffer.flip();
        while (buffer.hasRemaining()) {
            segment.bytes += segment.channel.write(buffer, segment.bytes);
        }
        unsynced.add(segment);
    }

    @Override
    public void truncateFrom(long index) {
        if (index < 1) {
            throw new IllegalArgumentException("index " + index);
        }
        if (index > size) {
            return;
        }
        try {
            Segment keep = segmentFor(index);
            while (segments.getLast() != keep) {
                Segment dropped = segments.removeLast();
                unsynced.remove(dropped);
                dropped.channel.close();
                Files.delete(dropped.path);
                directoryChanged = true;
            }
            long offset = offsets[(int) index - 1];
            keep.channel.truncate(offset);
            keep.bytes = offset;
            unsynced.add(keep);
            for (long i = index; i <= size; i++) {
                cache.remove(i);
            }
            size = (int) index - 1;
        } catch (IOException e) {
            throw new UncheckedIOException("truncate failed", e);
        }
    }

    @Override
    public void sync() {
        if (!fsync) {
            unsynced.clear();
            return;
        }
        try {
            for (Segment segment : unsynced) {
                segment.channel.force(false);
            }
            unsynced.clear();
            if (directoryChanged) {
                Directories.fsync(dir);
                directoryChanged = false;
            }
        } catch (IOException e) {
            // After a failed fsync the page cache state is unknown; the only safe move is to stop.
            throw new UncheckedIOException("fsync failed", e);
        }
    }

    @Override
    public void close() {
        for (Segment segment : segments) {
            try {
                segment.channel.close();
            } catch (IOException e) {
                log.warn("closing {}", segment.path, e);
            }
        }
        segments.clear();
    }

    // ---------------------------------------------------------------- recovery

    private void recover() throws IOException {
        List<Path> files;
        try (Stream<Path> listing = Files.list(dir)) {
            files = listing.filter(p -> p.getFileName().toString().endsWith(SUFFIX))
                    .sorted((a, b) -> Long.compare(firstIndexOf(a), firstIndexOf(b)))
                    .toList();
        }
        for (int f = 0; f < files.size(); f++) {
            Path path = files.get(f);
            long first = firstIndexOf(path);
            if (first != size + 1) {
                log.warn("segment {} does not continue the log at index {}; discarding it and {} later segment(s)",
                        path.getFileName(), size + 1, files.size() - f - 1);
                deleteAll(files.subList(f, files.size()));
                return;
            }
            FileChannel channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            Segment segment = new Segment(first, path, channel, 0);
            segments.add(segment);
            long validBytes = scan(segment);
            long fileBytes = channel.size();
            if (validBytes < fileBytes) {
                log.warn("torn or corrupt record in {} at offset {} ({} trailing bytes); truncating the log at index {}",
                        path.getFileName(), validBytes, fileBytes - validBytes, size + 1);
                channel.truncate(validBytes);
                channel.force(true);
                deleteAll(files.subList(f + 1, files.size()));
                return;
            }
        }
    }

    /** Indexes every valid record of {@code segment}; returns the byte length of the valid prefix. */
    private long scan(Segment segment) throws IOException {
        long fileBytes = segment.channel.size();
        ByteBuffer buf = ByteBuffer.allocate((int) fileBytes);
        readFully(segment.channel, buf, 0);
        byte[] bytes = buf.array();
        int pos = 0;
        long previousTerm = size == 0 ? 0 : terms[size - 1];
        while (pos + RECORD_HEADER <= bytes.length) {
            int length = ByteBuffer.wrap(bytes, pos, 4).getInt();
            int crc = ByteBuffer.wrap(bytes, pos + 4, 4).getInt();
            int bodyStart = pos + RECORD_HEADER;
            if (length <= ENTRY_HEADER || length > bytes.length - bodyStart) {
                break;
            }
            if (crc32c(bytes, bodyStart, length) != crc) {
                break;
            }
            LogEntry e = decode(bytes, bodyStart, length);
            if (e.index() != size + 1 || e.term() < previousTerm) {
                break;
            }
            addIndex(e.term(), pos);
            previousTerm = e.term();
            pos = bodyStart + length;
        }
        segment.bytes = pos;
        return pos;
    }

    private void deleteAll(List<Path> paths) throws IOException {
        for (Path p : paths) {
            Files.deleteIfExists(p);
        }
        Directories.fsync(dir);
    }

    // ---------------------------------------------------------------- helpers

    private Segment createSegment(long firstIndex) throws IOException {
        Path path = dir.resolve(String.format("%020d%s", firstIndex, SUFFIX));
        FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE);
        Segment segment = new Segment(firstIndex, path, channel, 0);
        segments.add(segment);
        directoryChanged = true;
        return segment;
    }

    private Segment segmentFor(long index) {
        int lo = 0;
        int hi = segments.size() - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (segments.get(mid).firstIndex <= index) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        return segments.get(lo);
    }

    private void addIndex(long term, long offset) {
        if (size == terms.length) {
            terms = Arrays.copyOf(terms, size * 2);
            offsets = Arrays.copyOf(offsets, size * 2);
        }
        terms[size] = term;
        offsets[size] = offset;
        size++;
    }

    private void checkIndex(long index) {
        if (index < 1 || index > size) {
            throw new IndexOutOfBoundsException("index " + index + ", lastIndex " + size);
        }
    }

    private static long firstIndexOf(Path path) {
        String name = path.getFileName().toString();
        return Long.parseLong(name.substring(0, name.length() - SUFFIX.length()));
    }

    private static byte[] encode(LogEntry e) {
        int length = ENTRY_HEADER + e.command().length;
        ByteBuffer buf = ByteBuffer.allocate(RECORD_HEADER + length);
        buf.putInt(length);
        buf.putInt(0);
        buf.putLong(e.term());
        buf.putLong(e.index());
        buf.put(e.command());
        byte[] bytes = buf.array();
        ByteBuffer.wrap(bytes).putInt(4, crc32c(bytes, RECORD_HEADER, length));
        return bytes;
    }

    private static LogEntry decode(byte[] bytes, int offset, int length) {
        ByteBuffer buf = ByteBuffer.wrap(bytes, offset, length);
        long term = buf.getLong();
        long index = buf.getLong();
        byte[] command = new byte[length - ENTRY_HEADER];
        buf.get(command);
        return new LogEntry(term, index, command);
    }

    private static int crc32c(byte[] bytes, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }

    private static void readFully(FileChannel channel, ByteBuffer buf, long position) throws IOException {
        while (buf.hasRemaining()) {
            int n = channel.read(buf, position + buf.position());
            if (n < 0) {
                throw new IOException("unexpected end of file");
            }
        }
    }
}
