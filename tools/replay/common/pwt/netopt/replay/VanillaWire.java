package pwt.netopt.replay;

import pwt.netopt.core.protocol.VarIntCodec;

import java.util.zip.Deflater;

/** Per-packet JDK zlib-6 reference including PacketLength and DataLength. */
final class VanillaWire implements AutoCloseable {
    private final Deflater deflater = new Deflater(6);
    private final byte[] buffer = new byte[8192];

    int bytes(byte[] packet) {
        int body;
        if (packet.length < 256) {
            body = packet.length + 1;
        } else {
            deflater.reset();
            deflater.setInput(packet);
            deflater.finish();
            body = VarIntCodec.encodedSize(packet.length);
            while (!deflater.finished()) {
                body += deflater.deflate(buffer);
            }
        }
        return VarIntCodec.encodedSize(body) + body;
    }

    @Override
    public void close() {
        deflater.end();
    }
}
