package dev.pratham.raftkv.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.pratham.raftkv.raft.LogEntry;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileRaftLogTest {

    @TempDir
    Path dir;

    private static LogEntry entry(long term, long index) {
        return new LogEntry(term, index, ("command-" + index).getBytes(StandardCharsets.UTF_8));
    }

    private static List<LogEntry> entries(long term, long from, long to) {
        List<LogEntry> out = new ArrayList<>();
        for (long i = from; i <= to; i++) {
            out.add(entry(term, i));
        }
        return out;
    }

    @Test
    void appendAndReadBack() {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 3));
            log.append(List.of(entry(2, 4)));
            log.sync();

            assertThat(log.lastIndex()).isEqualTo(4);
            assertThat(log.lastTerm()).isEqualTo(2);
            assertThat(log.term(0)).isZero();
            assertThat(log.get(2)).isEqualTo(entry(1, 2));
            assertThat(log.slice(2, 5)).containsExactly(entry(1, 2), entry(1, 3), entry(2, 4));
        }
    }

    @Test
    void reopenRecoversEverythingSynced() {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 100));
            log.sync();
        }
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(100);
            assertThat(log.get(57)).isEqualTo(entry(1, 57));
        }
    }

    @Test
    void rejectsGapsInIndices() {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 2));
            assertThatThrownBy(() -> log.append(List.of(entry(1, 4)))).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void truncateDropsSuffixAndSurvivesReopen() {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 10));
            log.truncateFrom(6);
            log.append(entries(2, 6, 7));
            log.sync();
            assertThat(log.lastIndex()).isEqualTo(7);
            assertThat(log.get(6)).isEqualTo(entry(2, 6));
        }
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(7);
            assertThat(log.term(5)).isEqualTo(1);
            assertThat(log.term(6)).isEqualTo(2);
        }
    }

    @Test
    void rollsSegmentsAndTruncatesAcrossThem() throws IOException {
        int n = FileRaftLog.MAX_SEGMENT_ENTRIES * 2 + 10;
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, n));
            log.sync();
        }
        assertThat(segmentFiles()).hasSize(3);
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(n);
            log.truncateFrom(100);
            log.sync();
        }
        assertThat(segmentFiles()).hasSize(1);
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(99);
            log.append(entries(3, 100, 110));
            assertThat(log.get(110)).isEqualTo(entry(3, 110));
        }
    }

    @Test
    void tornLastRecordIsCutOff() throws IOException {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 5));
            log.sync();
        }
        Path segment = segmentFiles().getFirst();
        long size = Files.size(segment);
        try (RandomAccessFile f = new RandomAccessFile(segment.toFile(), "rw")) {
            f.setLength(size - 3); // crash halfway through writing entry 5
        }

        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(4);
            log.append(List.of(entry(2, 5)));
            log.sync();
        }
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(5);
            assertThat(log.get(5)).isEqualTo(entry(2, 5));
        }
    }

    @Test
    void garbageAfterLastRecordIsCutOff() throws IOException {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 3));
            log.sync();
        }
        Path segment = segmentFiles().getFirst();
        Files.write(segment, new byte[] {0, 0, 0, 40, 1, 2, 3}, java.nio.file.StandardOpenOption.APPEND);

        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(3);
        }
        assertThat(Files.size(segment)).isLessThan(100);
    }

    @Test
    void corruptedRecordIsDetectedByCrc() throws IOException {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, 5));
            log.sync();
        }
        Path segment = segmentFiles().getFirst();
        byte[] bytes = Files.readAllBytes(segment);
        int recordSize = bytes.length / 5;
        bytes[3 * recordSize + 20] ^= 0x40; // flip a bit inside entry 4
        Files.write(segment, bytes);

        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            assertThat(log.lastIndex()).isEqualTo(3);
        }
    }

    @Test
    void readOfCorruptedEntryFailsLoudly() throws IOException {
        try (FileRaftLog log = FileRaftLog.open(dir, true)) {
            log.append(entries(1, 1, FileRaftLog.MAX_SEGMENT_ENTRIES * 3));
            log.sync();
            // Entry 2 is no longer cached; corrupt it underneath the open log.
            Path segment = segmentFiles().getFirst();
            byte[] bytes = Files.readAllBytes(segment);
            try (RandomAccessFile f = new RandomAccessFile(segment.toFile(), "rw")) {
                int offset = bytes.length / FileRaftLog.MAX_SEGMENT_ENTRIES + 30;
                f.seek(offset);
                f.write(bytes[offset] ^ 0x01);
            }
            assertThatThrownBy(() -> log.get(2)).isInstanceOf(UncheckedIOException.class).hasMessageContaining("index 2");
        }
    }

    private List<Path> segmentFiles() throws IOException {
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(p -> p.toString().endsWith(".seg")).sorted().toList();
        }
    }
}
