package pwt.netopt.replay;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** Independent, versioned fixture format. The transport receives only the opaque packet bytes. */
record TrafficTrace(int durationMs, long seed, List<Event> events) {
    private static final int MAGIC = 0x50575231; // PWR1
    static final int S2C = 0, C2S = 1, PRIORITY = 2, RESET = 3;

    record Event(int ms, int kind, String type, byte[] packet) {}

    void write(Path path) throws IOException {
        try (var out = new DataOutputStream(new BufferedOutputStream(
                new GZIPOutputStream(Files.newOutputStream(path), 65536)))) {
            out.writeInt(MAGIC);
            out.writeInt(durationMs);
            out.writeLong(seed);
            out.writeInt(events.size());
            for (Event e : events) {
                out.writeInt(e.ms);
                out.writeByte(e.kind);
                out.writeUTF(e.type);
                out.writeInt(e.packet.length);
                out.write(e.packet);
            }
        }
    }

    static TrafficTrace read(Path path) throws IOException {
        try (var in = new DataInputStream(new BufferedInputStream(
                new GZIPInputStream(Files.newInputStream(path), 65536)))) {
            if (in.readInt() != MAGIC) throw new IOException("Unsupported replay format");
            int duration = in.readInt();
            long seed = in.readLong();
            int count = in.readInt();
            if (duration <= 0 || count < 1 || count > 2_000_000) throw new IOException("Bad replay header");
            var events = new ArrayList<Event>(count);
            int last = 0;
            long bytes = 0;
            for (int i = 0; i < count; i++) {
                int ms = in.readInt(), kind = in.readUnsignedByte();
                String type = in.readUTF();
                int size = in.readInt();
                if (ms < last || ms >= duration || kind > RESET || (kind == RESET) != (size == 0)
                        || size < 0 || size > (8 << 20) || (bytes += size) > (512L << 20)) {
                    throw new IOException("Invalid replay event " + i);
                }
                byte[] packet = new byte[size];
                in.readFully(packet);
                events.add(new Event(ms, kind, type, packet));
                last = ms;
            }
            if (in.read() != -1) throw new IOException("Trailing replay bytes");
            return new TrafficTrace(duration, seed, List.copyOf(events));
        }
    }

    static String sha256(Path path) throws IOException {
        try (var in = new DigestInputStream(Files.newInputStream(path), MessageDigest.getInstance("SHA-256"))) {
            in.transferTo(java.io.OutputStream.nullOutputStream());
            return HexFormat.of().formatHex(in.getMessageDigest().digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
