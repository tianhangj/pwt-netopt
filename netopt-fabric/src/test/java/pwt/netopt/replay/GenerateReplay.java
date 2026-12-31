package pwt.netopt.replay;

import net.minecraft.SharedConstants;
import net.minecraft.core.RegistryAccess;
import net.minecraft.server.Bootstrap;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.stream.Collectors;

import static pwt.netopt.replay.TrafficTrace.*;

/** Deterministic one-connection scenarios constrained by per-type, per-player-hour counters. */
public final class GenerateReplay {
    private static final long SEED = 20261213L;
    private static final Set<String> PRIORITIES = Set.of("PLAY:KEEP_ALIVE", "PLAY:PONG_RESPONSE",
            "PLAY:ACKNOWLEDGE_BLOCK_CHANGES", "PLAY:PLAYER_POSITION", "PLAY:SET_SLOT", "PLAY:DISCONNECT");

    record Target(String type, boolean inbound, long packets, long raw, long wire, double scale) {
        int count() { return (int) Math.round(packets * scale); }
        double mean() { return (double) raw / packets; }
    }

    private record Schedule(int ms, int order, Target target, int index) {}

    public static void main(String[] args) throws Exception {
        Path out = Path.of(args.length > 0 ? args[0] : "run/replay/v1");
        Path region = Path.of(args.length > 1 ? args[1] : "run/server/world/dimensions/minecraft/overworld/region");
        Path manifestPath = out.resolve("manifest.sha256");
        if (Files.exists(manifestPath)) {
            throw new IOException("Choose a new output directory to preserve the frozen traces: " + out);
        }
        var profiles = Files.readAllLines(out.resolve("profiles.tsv")).stream().skip(1)
                .map(line -> line.split("\t"))
                .collect(Collectors.groupingBy(r -> r[0], LinkedHashMap::new, Collectors.toList()));
        SharedConstants.tryDetectVersion();
        Bootstrap.bootStrap();
        var access = Terrain.registries();
        var terrain = Terrain.load(region, access);
        try (var report = new PrintWriter(Files.newBufferedWriter(out.resolve("fit.tsv")));
             var manifest = new PrintWriter(Files.newBufferedWriter(out.resolve("manifest.tmp")))) {
            report.println("scenario\tdirection\ttype\tsource\ttarget_packets\tpackets\ttarget_payload\tpayload\ttarget_wire\tzlib_wire");
            for (var profile : profiles.entrySet()) {
                var targets = new ArrayList<Target>();
                int duration = Integer.parseInt(profile.getValue().getFirst()[1]);
                for (var row : profile.getValue()) {
                    for (int j : new int[] {4, 7}) {
                        long n = Long.parseLong(row[j]);
                        if (n > 0) targets.add(new Target(row[3], j == 7, n, Long.parseLong(row[j + 1]),
                                Long.parseLong(row[j + 2]), (double) duration / Long.parseLong(row[2])));
                    }
                }
                String profileName = profile.getKey();
                long seed = SEED + profileName.hashCode();
                var plan = schedule(targets, duration * 20, new Random(seed));
                List<String> cases = switch (profileName) {
                    case "mean" -> List.of("mean", "natural");
                    case "explore" -> List.of("explore", "revisit", "changed");
                    default -> List.of(profileName);
                };
                for (String name : cases) {
                    var trace = generate(name, seed, duration, targets, plan, access, terrain, report);
                    Path path = out.resolve(name + ".pwr.gz");
                    trace.write(path);
                    manifest.println(TrafficTrace.sha256(path) + "  " + path.getFileName());
                    System.out.printf("%s: %,d events (%d s)%n", name, trace.events().size(), duration);
                }
            }
            if (manifest.checkError() || report.checkError()) throw new IOException("Failed to write replay metadata");
        }
        Files.move(out.resolve("manifest.tmp"), manifestPath, StandardCopyOption.ATOMIC_MOVE);
    }

    private static List<Schedule> schedule(List<Target> targets, int ticks, Random rng) {
        var events = new ArrayList<Schedule>();
        int batches = targets.stream().filter(t -> t.type.equals("PLAY:CHUNK_BATCH_END")).mapToInt(Target::count).sum();
        for (var t : targets) {
            int count = t.count();
            int groupSize = switch (t.type) {
                case "PLAY:CHUNK_DATA" -> Math.clamp(Math.round((float) count / Math.max(1, batches)), 1, 24);
                case "PLAY:ENTITY_VELOCITY", "PLAY:ENTITY_RELATIVE_MOVE" -> Math.max(1, count / ticks / 3);
                case "PLAY:PLAYER_INFO_UPDATE", "PLAY:UPDATE_SCORE", "PLAY:TEAMS" -> Math.min(8, count);
                case "CUSTOM:tiscm:network/v1" -> 4;
                default -> 1;
            };
            for (int i = 0; i < count; i += groupSize) {
                int n = Math.min(groupSize, count - i);
                int tick = (int) ((i + rng.nextDouble() * n) * ticks / count);
                int offset = t.inbound ? rng.nextInt(50) : rng.nextInt(5) == 0 ? 1 + rng.nextInt(7) : 0;
                int order = rng.nextInt();
                for (int j = 0; j < n; j++) events.add(new Schedule(tick * 50 + offset, order, t, i + j));
            }
        }
        // Shuffle equal-time groups but preserve the order inside each group.
        events.sort(Comparator.comparingInt(Schedule::ms).thenComparingInt(Schedule::order));
        return events;
    }

    private static TrafficTrace generate(String name, long seed, int duration, List<Target> targets,
                                         List<Schedule> plan, RegistryAccess access, List<Terrain.Sample> terrain,
                                         PrintWriter report) {
        boolean returning = name.equals("revisit") || name.equals("changed");
        int entities = Math.clamp(plan.size() / (duration * 20) * 2, 32, 4096);
        var chosen = new ArrayList<Terrain.Sample>();
        var selector = new Selector(terrain, name, new Random(seed ^ 31));
        var lights = new Random(seed ^ 47);
        var events = new ArrayList<Event>();
        var stats = new LinkedHashMap<Target, Fit>();
        for (var target : targets) stats.put(target, new Fit());
        try (var packets = new MinecraftPackets(access, seed, entities); var zlib = new VanillaWire()) {
            for (var e : plan) {
                Target t = e.target;
                int kind = t.inbound ? C2S : PRIORITIES.contains(t.type) ? PRIORITY : S2C;
                byte[] packet;
                var fit = stats.get(t);
                if (t.type.equals("PLAY:CHUNK_DATA")) {
                    int firstPass = (t.count() + 1) / 2;
                    if (returning && chosen.size() >= firstPass) {
                        int index = chosen.size() - firstPass;
                        if (index == 0) events.add(new Event(e.ms, RESET, "RESET", new byte[0]));
                        var original = chosen.get(index);
                        packet = name.equals("changed") ? original.changed() : original.packet();
                        chosen.add(original);
                        fit.source = name.equals("changed") ? "region+edits" : "region+revisit";
                    } else {
                        var sample = selector.pick(t, fit);
                        chosen.add(sample);
                        if (sample.layered()) fit.layered++;
                        packet = sample.packet();
                        fit.source = "region";
                    }
                } else if (t.type.equals("PLAY:UPDATE_LIGHT")) {
                    packet = light(terrain, lights, t, fit);
                    fit.source = "region-light";
                } else {
                    packet = packets.make(t.inbound, t.type, e.ms / 50, e.index, t.mean());
                    fit.source = packets.source();
                }
                fit.count++;
                // The stats listener reads the payload after the packet ID. Keep the ID in the replay.
                fit.payload += packet.length - idBytes(packet);
                fit.wire += zlib.bytes(packet);
                events.add(new Event(e.ms, kind, t.type, packet));
            }
        }
        stats.forEach((t, fit) -> report.printf(Locale.ROOT, "%s\t%s\t%s\t%s\t%.5f\t%d\t%.3f\t%d\t%.3f\t%d%n",
                name, t.inbound ? "c2s" : "s2c", t.type, fit.source + (fit.layered > 0 ? "+layered=" + fit.layered : ""),
                t.packets * t.scale, fit.count, t.raw * t.scale, fit.payload, t.wire * t.scale, fit.wire));
        return new TrafficTrace(duration * 1000, seed, events);
    }

    private static int idBytes(byte[] packet) {
        int i = 0;
        while (i < packet.length - 1 && (packet[i] & 128) != 0) i++;
        return i + 1;
    }

    private static final class Fit {
        int count, layered;
        long payload, wire;
        String source = "unsampled";
    }

    /** Draw without replacement. Minimise cumulative errors against both measured chunk means.
     * No NetOpt output or cache decision is used in sampling. */
    private static final class Selector {
        final List<Terrain.Sample> available;
        final Random rng;
        final boolean natural;

        Selector(List<Terrain.Sample> all, String name, Random rng) {
            available = new ArrayList<>(all);
            if (!name.equals("mean")) available.removeIf(Terrain.Sample::layered);
            this.rng = rng;
            natural = name.equals("natural");
        }

        Terrain.Sample pick(Target target, Fit fit) {
            if (available.isEmpty()) throw new IllegalArgumentException("Insufficient distinct terrain samples");
            double raw = target.mean() * (fit.count + 1) - fit.payload;
            double wire = (double) target.wire / target.packets * (fit.count + 1) - fit.wire;
            int best = 0;
            double error = Double.POSITIVE_INFINITY;
            for (int i = 0; i < (natural ? 1 : 64); i++) {
                int j = rng.nextInt(available.size());
                var sample = available.get(j);
                double dr = (raw - (sample.packet().length - 1)) / target.mean();
                double dw = (wire - sample.wire()) * target.packets / target.wire;
                double score = dr * dr + dw * dw;
                if (score < error) {
                    best = j;
                    error = score;
                }
            }
            Collections.swap(available, best, available.size() - 1);
            return available.removeLast();
        }
    }

    private static byte[] light(List<Terrain.Sample> terrain, Random rng, Target target, Fit fit) {
        double need = target.mean() * (fit.count + 1) - fit.payload;
        byte[] best = null;
        for (int i = 0; i < 16; i++) {
            byte[] candidate = terrain.get(rng.nextInt(terrain.size())).light();
            if (best == null || Math.abs(candidate.length - 1 - need) < Math.abs(best.length - 1 - need)) best = candidate;
        }
        return best;
    }
}
