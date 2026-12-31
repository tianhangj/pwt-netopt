package pwt.netopt.replay;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pwt.netopt.core.protocol.NetOptConstants;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;
import static pwt.netopt.replay.TrafficTrace.*;

class ReplayTest {
    @Test
    void roundTripIsOrderedAndResetsKeepTheCache(@TempDir Path tmp) throws IOException {
        byte[] chunk = new byte[32_768];
        new Random(13).nextBytes(chunk);
        var trace = new TrafficTrace(300, 13L, List.of(
                new Event(0, S2C, "first", new byte[10]),
                new Event(50, S2C, "next", new byte[30]),
                new Event(50, PRIORITY, "p0", new byte[10]),
                new Event(101, S2C, "large", chunk),
                new Event(151, RESET, "reset", new byte[0]),
                new Event(200, S2C, "seen", chunk)));
        var path = tmp.resolve("small.pwr.gz");
        trace.write(path);
        String expected = sha256(path);
        var loaded = TrafficTrace.read(path);
        assertEquals(13L, loaded.seed());
        assertEquals(300, loaded.durationMs());
        assertArrayEquals(chunk, loaded.events().getLast().packet());
        loaded.write(path);
        assertEquals(expected, sha256(path));
        for (String preset : List.of("default", "off", "whole", "cache8", "l6w20c1024m32")) {
            var run = new ReplayRun(loaded.events(), false, ReplayBenchmark.preset(preset), true);
            run.encode();
            run.decode(true);
            assertArrayEquals(new int[]{1, 0, 0, 0, 0, 0}, run.delays);
            assertEquals(5, run.frameCount);
            if (preset.equals("off")) {
                assertEquals(0, run.candidates);
            } else {
                // Only the final CDC tail may be too short for admission. Every stored
                // byte must be referenced once after the dictionary reset.
                assertTrue(run.hitBytes > chunk.length - run.config.sessionCache().minEntryBytes());
                assertEquals(run.peakCache, run.hitBytes);
                assertEquals(2 * run.hitBytes, run.candidateBytes);
                assertEquals(run.stores, run.hits);
            }
            assertEquals(0, run.stores - run.entries);
        }
    }

    @Test
    void uploadIsAlwaysImmediateAndTinyFramesAreUncompressed() {
        var events = List.of(new Event(0, C2S, "small", new byte[255]),
                new Event(0, C2S, "large", new byte[256]), new Event(60, C2S, "small", new byte[1]));
        var run = new ReplayRun(events, true, ReplayBenchmark.preset("default"), true);
        run.encode();
        run.decode(true);
        assertEquals(3, run.frames.size());
        assertEquals(0, run.frames.get(0)[2]);
        assertEquals(NetOptConstants.FLAG_COMPRESSED, run.frames.get(1)[1]);
        assertEquals(0, run.frames.get(2)[1]);
        try (var vanilla = new VanillaWire()) {
            assertEquals(257 + 1, vanilla.bytes(new byte[255]));
            assertTrue(vanilla.bytes(new byte[256]) < 30);
        }
    }

    @Test
    void rejectsCorruptionOrTimeReversal(@TempDir Path tmp) throws IOException {
        Path path = tmp.resolve("corrupt.pwr.gz");
        var later = new Event(7, S2C, "later", new byte[10]);
        var earlier = new Event(1, S2C, "earlier", new byte[10]);
        new TrafficTrace(10, 0L, List.of(later, earlier)).write(path);
        assertThrows(IOException.class, () -> TrafficTrace.read(path));
        new TrafficTrace(10, 0L, List.of(earlier, later)).write(path);
        byte[] data = Files.readAllBytes(path);
        Files.write(path, Arrays.copyOf(data, data.length - 2));
        assertThrows(IOException.class, () -> TrafficTrace.read(path));
    }
}
