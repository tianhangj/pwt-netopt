package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.codec.NetOptSingleFrameEncoder;
import pwt.netopt.core.codec.TrafficObserver;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class NetOptPipelineTest {

    @Test
    void zstdNativeLibraryIsAvailable() {
        assertTrue(ZstdNativeAvailability.isAvailable(),
                "zstd-jni native library should load in test JVM: " + ZstdNativeAvailability.getLoadError());
    }

    @Test
    void s2cSingleSmallPacketIsSentPlaintextWithoutBatchFlag() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));

        byte[] payload = "tiny-entity-move-123".getBytes(StandardCharsets.UTF_8); // 20 B < 48 B
        enc.writeOneOutbound(Unpooled.copiedBuffer(payload));
        assertNull(enc.readOutbound(), "small packet should wait in batch buffer before flush");
        enc.writeOutbound(NetOptSignal.FLUSH_NOW);

        ByteBuf frame = enc.readOutbound();
        assertNotNull(frame);
        try {
            ByteBuf copy = frame.duplicate();
            int frameLen = VarIntCodec.read(copy);
            byte flags = copy.readByte();
            assertEquals(payload.length + 1, frameLen);
            assertEquals(NetOptConstants.FLAG_NONE, flags, "small single packet must bypass compression and batch header");

            assertTrue(dec.writeInbound(frame.retain()));
            ByteBuf decoded = dec.readInbound();
            assertNotNull(decoded);
            try {
                byte[] actual = new byte[decoded.readableBytes()];
                decoded.readBytes(actual);
                assertArrayEquals(payload, actual);
            } finally {
                decoded.release();
            }
        } finally {
            frame.release();
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void c2sDirectPassthroughThreshold256() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        AtomicLong c2sRaw = new AtomicLong();
        AtomicLong c2sWire = new AtomicLong();
        AtomicInteger c2sPkts = new AtomicInteger();
        TrafficObserver observer = new TrafficObserver() {
            @Override
            public void onC2sFrame(long rawBytes, long wireBytes, int packetCount) {
                c2sRaw.addAndGet(rawBytes);
                c2sWire.addAndGet(wireBytes);
                c2sPkts.addAndGet(packetCount);
            }
        };

        EmbeddedChannel enc = new EmbeddedChannel(new NetOptSingleFrameEncoder(cfg, true, observer));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, true));

        byte[] small = new byte[100];
        Arrays.fill(small, (byte) 'A');
        byte[] large = new byte[1024];
        Arrays.fill(large, (byte) 'B');

        assertTrue(enc.writeOutbound(Unpooled.wrappedBuffer(small)));
        assertTrue(enc.writeOutbound(Unpooled.wrappedBuffer(large)));

        ByteBuf f1 = enc.readOutbound();
        ByteBuf f2 = enc.readOutbound();
        assertNotNull(f1);
        assertNotNull(f2);
        try {
            ByteBuf d1 = f1.duplicate();
            VarIntCodec.read(d1);
            assertEquals(NetOptConstants.FLAG_NONE, d1.readByte(), "C2S < 256B must not be compressed");

            ByteBuf d2 = f2.duplicate();
            VarIntCodec.read(d2);
            assertEquals(NetOptConstants.FLAG_COMPRESSED, d2.readByte(), "C2S >= 256B must be compressed");

            assertTrue(dec.writeInbound(f1.retain(), f2.retain()));
            assertBytesEqual(small, dec.readInbound());
            assertBytesEqual(large, dec.readInbound());

            assertEquals(small.length + large.length, c2sRaw.get());
            assertEquals(2, c2sPkts.get());
            assertTrue(c2sWire.get() < c2sRaw.get());
        } finally {
            f1.release();
            f2.release();
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void batchFrameAndStreamingZstdCrossFrameDictionaryReuse() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        AtomicInteger frames = new AtomicInteger();
        AtomicInteger packets = new AtomicInteger();
        TrafficObserver obs = new TrafficObserver() {
            @Override
            public void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int frameCount) {
                packets.addAndGet(packetCount);
                frames.addAndGet(frameCount);
            }
        };

        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg, obs));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        try {
            // 构造一段重复度高的数据块，发送两次独立批帧，验证第二帧利用了 64KB 滑动窗口
            byte[] template = ("{\"scoreboard\":\"survival\",\"entity_velocity\":[12,-34,56],\"team\":\"pwt_members\"}".repeat(8))
                    .getBytes(StandardCharsets.UTF_8);

            List<byte[]> batch1 = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                byte[] pkt = Arrays.copyOf(template, template.length);
                pkt[pkt.length - 1] = (byte) ('0' + i);
                batch1.add(pkt);
                enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
            }
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf wireFrame1 = enc.readOutbound();
            assertNotNull(wireFrame1);
            int size1 = wireFrame1.readableBytes();

            for (byte[] pkt : batch1) {
                enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
            }
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf wireFrame2 = enc.readOutbound();
            assertNotNull(wireFrame2);
            int size2 = wireFrame2.readableBytes();

            assertTrue(size2 < size1, "Second identical batch should compress smaller via streaming Zstd window ("
                    + size2 + " vs " + size1 + ")");

            // 解压并验证 12 个包全部字节级一致
            assertTrue(dec.writeInbound(wireFrame1, wireFrame2));
            for (int round = 0; round < 2; round++) {
                for (byte[] expected : batch1) {
                    assertBytesEqual(expected, dec.readInbound());
                }
            }
            assertNull(dec.readInbound());
            assertEquals(2, frames.get());
            assertEquals(12, packets.get());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void resetWindowSyncFrameResetsStreamingStateCleanly() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        try {
            byte[] payloadA = ("SERVER_A_WORLD_STATE_" + "ABCDEF1234567890".repeat(20)).getBytes(StandardCharsets.UTF_8);
            byte[] payloadB = ("SERVER_B_WORLD_STATE_" + "XYZ9876543210ABC".repeat(20)).getBytes(StandardCharsets.UTF_8);

            enc.writeOutbound(Unpooled.wrappedBuffer(payloadA));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf frameA = enc.readOutbound();
            assertNotNull(frameA);

            // 切服重置窗口
            enc.writeOutbound(NetOptSignal.RESET_WINDOW);
            ByteBuf resetFrame = enc.readOutbound();
            assertNotNull(resetFrame);

            // 发送新子服数据
            enc.writeOutbound(Unpooled.wrappedBuffer(payloadB));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf frameB = enc.readOutbound();
            assertNotNull(frameB);

            // 逐字节模拟 TCP 分片投递
            ByteBuf combined = Unpooled.buffer();
            try {
                combined.writeBytes(frameA);
                combined.writeBytes(resetFrame);
                combined.writeBytes(frameB);
                while (combined.isReadable()) {
                    int step = Math.min(7, combined.readableBytes());
                    dec.writeInbound(combined.readRetainedSlice(step));
                }
            } finally {
                combined.release();
                frameA.release();
                resetFrame.release();
                frameB.release();
            }

            assertBytesEqual(payloadA, dec.readInbound());
            assertBytesEqual(payloadB, dec.readInbound());
            assertNull(dec.readInbound());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void bundleBoundaryPreventsMidBundleFlush() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        try {
            byte[] bigChunk = new byte[10_000];
            Arrays.fill(bigChunk, (byte) 42);

            enc.writeOutbound(NetOptSignal.BUNDLE_START);
            enc.writeOutbound(Unpooled.wrappedBuffer(bigChunk));
            enc.writeOutbound(Unpooled.wrappedBuffer(bigChunk)); // 20 KB > 16 KB soft threshold
            enc.writeOutbound(NetOptSignal.FLUSH_NOW); // must be deferred while inBundle!
            assertNull(enc.readOutbound(), "Encoder must not split a Bundle mid-way on threshold or FLUSH_NOW");

            enc.writeOutbound(NetOptSignal.BUNDLE_END);
            ByteBuf wire = enc.readOutbound();
            assertNotNull(wire, "Bundle end should flush buffered batch");

            assertTrue(dec.writeInbound(wire));
            assertBytesEqual(bigChunk, dec.readInbound());
            assertBytesEqual(bigChunk, dec.readInbound());
            assertNull(dec.readInbound());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void oversizedSinglePacketBypassesBatchAccumulator() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        try {
            byte[] small = "hello-before-huge-chunk".getBytes(StandardCharsets.UTF_8);
            byte[] huge = new byte[128 * 1024]; // 128 KB > 64 KB maxBatchBytes
            new Random(42).nextBytes(huge);

            enc.writeOutbound(Unpooled.wrappedBuffer(small));
            enc.writeOutbound(Unpooled.wrappedBuffer(huge));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);

            ByteBuf out;
            while ((out = enc.readOutbound()) != null) {
                dec.writeInbound(out);
            }
            assertBytesEqual(small, dec.readInbound());
            assertBytesEqual(huge, dec.readInbound());
            assertNull(dec.readInbound());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void batchOnlyFallbackWithoutZstdWorks() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(false, true);
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        try {
            List<byte[]> sent = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                byte[] pkt = ("batch-only-pkt-" + i + "-payload").getBytes(StandardCharsets.UTF_8);
                sent.add(pkt);
                enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
            }
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf wire = enc.readOutbound();
            assertNotNull(wire);
            ByteBuf dup = wire.duplicate();
            VarIntCodec.read(dup);
            byte flags = dup.readByte();
            assertEquals(NetOptConstants.FLAG_BATCH, flags, "batch-only mode must not set FLAG_COMPRESSED");

            assertTrue(dec.writeInbound(wire));
            for (byte[] expected : sent) {
                assertBytesEqual(expected, dec.readInbound());
            }
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void decoderRejectsCorruptAndCompressedWhenDisabled() {
        NetOptCodecConfig noZstd = NetOptCodecConfig.defaultS2c(false, true);
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(noZstd, false));
        try {
            ByteBuf fakeCompressed = Unpooled.buffer();
            VarIntCodec.write(fakeCompressed, 4);
            fakeCompressed.writeByte(NetOptConstants.FLAG_COMPRESSED);
            fakeCompressed.writeBytes(new byte[]{1, 2, 3});
            assertThrows(CorruptedFrameException.class, () -> dec.writeInbound(fakeCompressed));
        } finally {
            try {
                dec.finishAndReleaseAll();
            } catch (CorruptedFrameException ignored) {
                // Expected leftover corrupt bytes in ByteToMessageDecoder on close
            }
        }

        EmbeddedChannel dec2 = new EmbeddedChannel(new NetOptFrameDecoder(noZstd, false));
        try {
            ByteBuf emptyNoReset = Unpooled.buffer();
            VarIntCodec.write(emptyNoReset, 1);
            emptyNoReset.writeByte(NetOptConstants.FLAG_NONE);
            assertThrows(CorruptedFrameException.class, () -> dec2.writeInbound(emptyNoReset));
        } finally {
            dec2.finishAndReleaseAll();
        }
    }

    private static void assertBytesEqual(byte[] expected, Object msg) {
        assertNotNull(msg, "Expected ByteBuf message");
        assertInstanceOf(ByteBuf.class, msg);
        ByteBuf actual = (ByteBuf) msg;
        try {
            byte[] bytes = new byte[actual.readableBytes()];
            actual.readBytes(bytes);
            assertArrayEquals(expected, bytes);
        } finally {
            ReferenceCountUtil.release(actual);
        }
    }
}
