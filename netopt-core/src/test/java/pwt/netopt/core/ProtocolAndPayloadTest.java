package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.CorruptedFrameException;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.config.SimpleToml;
import pwt.netopt.core.protocol.AckPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ProtocolAndPayloadTest {

    @Test
    void varIntRoundTripAndPartialRead() {
        int[] samples = {0, 1, 127, 128, 255, 16383, 16384, 65536, 2_097_151, 8 * 1024 * 1024, Integer.MAX_VALUE};
        for (int v : samples) {
            ByteBuf buf = Unpooled.buffer();
            try {
                VarIntCodec.write(buf, v);
                assertEquals(VarIntCodec.encodedSize(v), buf.readableBytes(), "size mismatch for " + v);

                // Partial check
                if (buf.readableBytes() > 1) {
                    ByteBuf partial = buf.slice(0, buf.readableBytes() - 1);
                    assertEquals(-1, VarIntCodec.tryReadLength(partial));
                    assertEquals(0, partial.readerIndex(), "readerIndex must be restored on partial read");
                }

                assertEquals(v, VarIntCodec.tryReadLength(buf));
                assertFalse(buf.isReadable());
            } finally {
                buf.release();
            }
        }
    }

    @Test
    void varIntRejectsOversized() {
        ByteBuf buf = Unpooled.wrappedBuffer(new byte[]{(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01});
        try {
            assertThrows(CorruptedFrameException.class, () -> VarIntCodec.tryReadLength(buf));
        } finally {
            buf.release();
        }
    }

    @Test
    void negotiateAndAckRoundTrip() {
        NegotiatePayload neg = NegotiatePayload.createDefault(true, 65536);
        byte[] negBytes = neg.toBytes();
        NegotiatePayload decodedNeg = NegotiatePayload.fromBytes(negBytes);
        assertEquals(neg, decodedNeg);
        assertTrue(decodedNeg.supportsZstd());
        assertTrue(decodedNeg.supportsBatch());

        AckPayload ack = new AckPayload(NetOptConstants.PROTOCOL_VERSION, NetOptConstants.CAP_BATCH_FRAME);
        byte[] ackBytes = ack.toBytes();
        AckPayload decodedAck = AckPayload.fromBytes(ackBytes);
        assertEquals(ack, decodedAck);
        assertFalse(decodedAck.supportsZstd());
        assertTrue(decodedAck.supportsBatch());
    }

    @Test
    void simpleTomlParsesSectionsListsAndComments() {
        String raw = """
                # 顶部注释
                policy = "REQUIRED"
                handshake-timeout-ms = 3000
                debug-pipeline = true
                optional-players = [
                    "00000000-0000-0000-0000-000000000001", # 内联注释
                    "Steve"
                ]

                [compression]
                window-log = 16
                level = 1
                flush-interval-ms = 8
                """;
        SimpleToml toml = SimpleToml.parse(raw);
        assertEquals("REQUIRED", toml.getString("policy", "OPTIONAL"));
        assertEquals(3000, toml.getInt("handshake-timeout-ms", 1000));
        assertTrue(toml.getBoolean("debug-pipeline", false));
        assertEquals(List.of("00000000-0000-0000-0000-000000000001", "Steve"), toml.getStringList("optional-players"));
        assertEquals(16, toml.getInt("compression.window-log", 12));
        assertEquals(1, toml.getInt("compression.level", 0));
        assertEquals(8, toml.getInt("compression.flush-interval-ms", 20));
    }
}
