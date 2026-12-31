package pwt.netopt.replay;

import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptCodecConfig.AdaptiveFlushConfig;
import pwt.netopt.core.codec.NetOptCodecConfig.LargePacketConfig;
import pwt.netopt.core.codec.NetOptCodecConfig.SessionCacheConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.regex.Pattern;

import static pwt.netopt.replay.TrafficTrace.*;

public final class ReplayBenchmark {
    private static final String PRESETS = "default,off,whole,cache8,cdc1k,cdc4k,level3,level5,level7,w21,delay4";
    private static final Pattern CUSTOM = Pattern.compile("l(-?\\d+)w(\\d+)c(\\d+)m(\\d+)");
    private static final String HEADER = "trace,sha256,direction,preset,level,window_log,cdc_avg,cache_mib,flush_max_ms,"
            + "packets,frames,raw_bytes,zlib_bytes,wire_bytes,wire_raw_pct,vs_zlib_pct,kib_s,packets_frame,large_wire,"
            + "candidates,hits,hit_pct,candidate_bytes,hit_bytes,hit_bytes_pct,evictions,peak_cache_bytes,"
            + "p95_wait_ms,p99_wait_ms,max_wait_ms,encode_ms,decode_ms,encode_mib_s,encode_kpps,iterations,jdk";

    public static void main(String[] args) throws IOException {
        Locale.setDefault(Locale.ROOT);
        if (!ZstdNativeAvailability.isAvailable()) throw new IllegalStateException("Zstd unavailable; refusing a mislabeled run");
        Path dir = Path.of(args.length > 0 ? args[0] : "run/replay/v1");
        Path output = Path.of(args.length > 1 ? args[1] : "build/replay/results.csv");
        int rounds = args.length > 2 ? Integer.parseInt(args[2]) : 3;
        if (rounds < 1 || rounds > 99 || rounds % 2 == 0) throw new IllegalArgumentException("Use 1..99 odd rounds");
        Set<String> filter = args.length > 3 && !args[3].equals("all") ? new HashSet<>(List.of(args[3].split(","))) : null;
        String[] presets = (args.length > 4 && !args[4].equals("all") ? args[4] : PRESETS).split(",");
        var files = new LinkedHashMap<Path, String>();
        for (String line : Files.readAllLines(dir.resolve("manifest.sha256"))) {
            String[] fields = line.split("  ");
            if (fields.length != 2 || !fields[1].matches("[a-z0-9_-]+\\.pwr\\.gz")) throw new IOException("Bad manifest");
            String name = fields[1].split("\\.")[0];
            if (filter != null && !filter.remove(name)) continue;
            Path path = dir.resolve(fields[1]);
            if (!TrafficTrace.sha256(path).equals(fields[0])) throw new IOException("Trace checksum mismatch: " + path);
            files.put(path, fields[0]);
        }
        if (files.isEmpty() || filter != null && !filter.isEmpty()) throw new IOException("Missing traces: " + filter);
        Files.createDirectories(output.toAbsolutePath().getParent());
        try (var out = new PrintWriter(Files.newBufferedWriter(output))) {
            out.println(HEADER);
            for (var entry : files.entrySet()) {
                String name = entry.getKey().getFileName().toString().split("\\.")[0];
                var trace = TrafficTrace.read(entry.getKey());
                for (boolean inbound : new boolean[]{false, true}) {
                    var events = trace.events().stream().filter(e -> (e.kind() == C2S) == inbound).toList();
                    if (!events.isEmpty()) bench(out, name, entry.getValue(), trace.durationMs(), events,
                            inbound, inbound ? new String[]{"default"} : presets, rounds);
                }
            }
            if (out.checkError()) throw new IOException("Failed to write " + output);
        }
        System.out.println("Verified, results: " + output.toAbsolutePath());
    }

    static NetOptCodecConfig preset(String name) {
        var d = LargePacketConfig.DEFAULT;
        var defaults = NetOptCodecConfig.defaultS2c(true, true, SessionCacheConfig.DEFAULT_CDC)
                .withLargePacket(d).withAdaptiveFlush(AdaptiveFlushConfig.DEFAULT);
        int level = d.compressionLevel(), window = d.windowLog(), avg = d.cdcAvgChunkBytes(), mib = 32;
        switch (name) {
            case "default" -> { return defaults; }
            case "off" -> { return defaults.withSessionCache(SessionCacheConfig.DISABLED).withLargePacket(d.withCdcEnabled(false)); }
            case "whole" -> { return defaults.withLargePacket(d.withCdcEnabled(false)); }
            case "cache8" -> mib = 8;
            case "cdc1k" -> avg = 1024;
            case "cdc4k" -> avg = 4096;
            case "level3" -> level = 3;
            case "level5" -> level = 5;
            case "level7" -> level = 7;
            case "w21" -> window = 21;
            case "delay4" -> {
                return defaults.withAdaptiveFlush(new AdaptiveFlushConfig(true, 1, 4, 60, 400, 120));
            }
            default -> {
                var m = CUSTOM.matcher(name);
                if (!m.matches()) throw new IllegalArgumentException("Unknown preset " + name);
                level = Integer.parseInt(m.group(1));
                window = Integer.parseInt(m.group(2));
                avg = Integer.parseInt(m.group(3));
                mib = Integer.parseInt(m.group(4));
            }
        }
        if (avg < 256 || avg > 65536 || mib < 1 || mib > 256) throw new IllegalArgumentException(name);
        var c = defaults.sessionCache();
        return defaults.withSessionCache(SessionCacheConfig.of(c.maxSlots(), mib << 20, c.minEntryBytes(), c.maxEntryBytes()))
                .withLargePacket(new LargePacketConfig(true, d.thresholdBytes(), window, level, true, avg / 4, avg, avg * 4));
    }

    private record Trial(String name, ReplayRun verified, long[] enc, long[] dec) {
        void sample(int index) {
            var run = new ReplayRun(verified.events, verified.inbound, verified.config, false);
            long encodeNs = run.encode();
            long decodeNs = verified.decode(false);
            if (run.wire != verified.wire || run.frameCount != verified.frameCount || run.hits != verified.hits) {
                throw new IllegalStateException("Non-deterministic result for " + name);
            }
            if (index >= 0) {
                enc[index] = encodeNs;
                dec[index] = decodeNs;
            }
        }
    }

    private static void bench(PrintWriter out, String name, String sha, int durationMs, List<Event> events,
                              boolean inbound, String[] presets, int rounds) {
        long zlib = 0, raw = 0;
        int packets = 0;
        try (var vanilla = new VanillaWire()) {
            for (var e : events) {
                if (e.kind() != RESET) {
                    packets++;
                    raw += e.packet().length;
                    zlib += vanilla.bytes(e.packet());
                }
            }
        }
        var trials = new ArrayList<Trial>();
        for (String preset : presets) {
            var verified = new ReplayRun(events, inbound, preset(preset), true);
            verified.encode();
            verified.decode(true);
            if (verified.raw != raw) throw new IllegalStateException("Raw counter mismatch");
            Arrays.sort(verified.delays);
            trials.add(new Trial(preset, verified, new long[rounds], new long[rounds]));
        }
        // The verification and warm-up passes are untimed. Rotate the order for subsequent passes.
        for (int r = -1; r < rounds; r++) {
            for (int j = 0; j < trials.size(); j++) trials.get((j + r + 1) % trials.size()).sample(r);
        }
        for (var trial : trials) {
            var run = trial.verified;
            var large = run.config.largePacket();
            double ms = medianMs(trial.enc), decodeMs = medianMs(trial.dec);
            int n = run.delays.length;
            double saved = 100.0 - percent(run.wire, zlib);
            out.printf("%s,%s,%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.4f,%.4f,%.3f,%.3f,%d,"
                            + "%d,%d,%.3f,%d,%d,%.3f,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%d,%s%n",
                    name, sha, inbound ? "c2s" : "s2c", trial.name, inbound ? run.config.compressionLevel() : large.compressionLevel(),
                    inbound ? run.config.windowLog() : large.windowLog(), inbound || !large.cdcEnabled() ? 0 : large.cdcAvgChunkBytes(),
                    inbound ? 0 : run.config.sessionCache().maxCacheBytes() >> 20, inbound ? 0 : run.config.adaptiveFlush().maxIntervalMs(),
                    packets, run.frameCount, raw, zlib, run.wire, percent(run.wire, raw), saved, run.wire * 1000.0 / durationMs / 1024,
                    (double) packets / run.frameCount, run.largeWire, run.candidates, run.hits, percent(run.hits, run.candidates),
                    run.candidateBytes, run.hitBytes, percent(run.hitBytes, run.candidateBytes), run.stores - run.entries,
                    run.peakCache, run.delays[(int) Math.ceil(n * .95) - 1], run.delays[(int) Math.ceil(n * .99) - 1],
                    run.delays[n - 1], ms, decodeMs, raw * 1000.0 / (1 << 20) / ms, packets / ms, rounds, Runtime.version());
            System.out.printf("%-9s %s %-14s wire=%8d vsZlib=%+6.2f%% hitBytes=%5.1f%% enc=%7.2f ms dec=%6.2f ms%n",
                    name, inbound ? "C2S" : "S2C", trial.name, run.wire, saved, percent(run.hitBytes, run.candidateBytes), ms, decodeMs);
        }
        out.flush();
    }

    private static double medianMs(long[] values) {
        Arrays.sort(values);
        return values[values.length / 2] / 1_000_000.0;
    }

    private static double percent(long n, long d) {
        return d == 0 ? 0 : 100.0 * n / d;
    }
}
