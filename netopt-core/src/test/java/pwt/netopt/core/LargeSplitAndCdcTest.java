package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.cache.FastCdcChunker;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.codec.TrafficObserver;
import pwt.netopt.core.protocol.AckPayload;
import pwt.netopt.core.protocol.NegotiateParamsPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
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

/**
 * 验证 v3 大小包独立流式 Zstd（小包 l3 + 大包 w20/l6 与 w21/l7）、FastCDC 块级去重、
 * 全命中免压保流、切服双流重置、Fail-Closed 校验与 v1/v2 向后兼容协商。
 */
class LargeSplitAndCdcTest {

    @Test
    void interleavedSmallAndLargePacketsPreserveStrictFifoAndStreamSeparation() {
        for (int[] wlLvl : new int[][]{{20, 6}, {21, 7}}) {
            int largeWl = wlLvl[0];
            int largeLvl = wlLvl[1];

            NetOptCodecConfig.LargePacketConfig largeCfg = new NetOptCodecConfig.LargePacketConfig(
                    true,
                    8192,
                    largeWl,
                    largeLvl,
                    true,
                    512,
                    2048,
                    8192
            );
            NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                    true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC)
                    .withLargePacket(largeCfg);

            AtomicInteger largeCallbacks = new AtomicInteger();
            AtomicLong totalObservedRaw = new AtomicLong();
            TrafficObserver observer = new TrafficObserver() {
                @Override
                public void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int frameCount) {
                    totalObservedRaw.addAndGet(rawBytes);
                }

                @Override
                public void onS2cLargePacket(long rawBytes, long wireBytes, int chunkCount,
                                             int hitChunks, int storeChunks, int evictedSlots) {
                    largeCallbacks.incrementAndGet();
                }
            };

            NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg, observer);
            NetOptFrameDecoder decoder = new NetOptFrameDecoder(cfg, false);
            EmbeddedChannel enc = new EmbeddedChannel(encoder);
            EmbeddedChannel dec = new EmbeddedChannel(decoder);
            enc.freezeTime();

            try {
                assertEquals(largeLvl, encoder.currentLargeCompressionLevel());
                assertEquals(3, encoder.currentCompressionLevel());

                List<byte[]> sent = new ArrayList<>();
                Random rng = new Random(2026L + largeWl);

                for (int i = 0; i < 6; i++) {
                    byte[] small1 = ("small-before-" + i + "-entity-move").getBytes(StandardCharsets.UTF_8);
                    byte[] small2 = ("small-before-2-" + i + "-velocity-update").getBytes(StandardCharsets.UTF_8);
                    byte[] large = new byte[16 * 1024 + i * 1024];
                    rng.nextBytes(large);
                    byte[] small3 = ("small-after-" + i + "-scoreboard").getBytes(StandardCharsets.UTF_8);

                    sent.add(small1);
                    sent.add(small2);
                    sent.add(large);
                    sent.add(small3);

                    enc.writeOneOutbound(Unpooled.wrappedBuffer(small1));
                    enc.writeOneOutbound(Unpooled.wrappedBuffer(small2));
                    enc.writeOneOutbound(Unpooled.wrappedBuffer(large));
                    enc.writeOneOutbound(Unpooled.wrappedBuffer(small3));
                }
                enc.writeOutbound(NetOptSignal.FLUSH_NOW);

                // 验证小包帧不带 FLAG_CACHE_TAGGED 且大包帧带 FLAG_LARGE_FRAME | FLAG_CACHE_TAGGED
                int smallFrames = 0;
                int largeFrames = 0;
                ByteBuf wire;
                while ((wire = enc.readOutbound()) != null) {
                    ByteBuf dup = wire.duplicate();
                    VarIntCodec.read(dup);
                    byte flags = dup.readByte();
                    if ((flags & NetOptConstants.FLAG_LARGE_FRAME) != 0) {
                        largeFrames++;
                        assertNotEquals(0, flags & NetOptConstants.FLAG_CACHE_TAGGED);
                    } else {
                        smallFrames++;
                        assertEquals(0, flags & NetOptConstants.FLAG_CACHE_TAGGED,
                                "Small-packet micro-batch must not carry FLAG_CACHE_TAGGED when large-split is enabled");
                    }
                    dec.writeInbound(wire);
                }

                assertEquals(6, largeFrames);
                assertEquals(6, largeCallbacks.get());
                assertTrue(smallFrames >= 6);

                long expectedRaw = 0;
                for (byte[] expected : sent) {
                    expectedRaw += expected.length;
                    assertBytesEqual(expected, dec.readInbound());
                }
                assertNull(dec.readInbound());
                assertEquals(expectedRaw, totalObservedRaw.get());
                assertEquals(encoder.sessionCacheUsedBytes(), decoder.sessionCacheUsedBytes());
                assertEquals(encoder.sessionCacheEntryCount(), decoder.sessionCacheEntryCount());
            } finally {
                enc.finishAndReleaseAll();
                dec.finishAndReleaseAll();
            }
        }
    }

    @Test
    void fastCdcChunkerIsDeterministicAcrossHeapAndDirectAndHitsCacheOnEditedAndShiftedChunks() {
        FastCdcChunker chunker = FastCdcChunker.defaultChunker();
        byte[] sample = new byte[40 * 1024];
        new Random(4242L).nextBytes(sample);

        ByteBuf heap = Unpooled.copiedBuffer(sample);
        ByteBuf direct = Unpooled.directBuffer(sample.length);
        direct.writeBytes(sample);
        try {
            List<Integer> heapCuts = collectCuts(chunker, heap);
            List<Integer> directCuts = collectCuts(chunker, direct);
            assertEquals(heapCuts, directCuts, "FastCDC cuts must be identical for heap and direct ByteBuf");
            assertEquals(0, heap.readerIndex(), "FastCDC must not mutate readerIndex");
            assertEquals(0, direct.readerIndex(), "FastCDC must not mutate readerIndex");
            assertTrue(heapCuts.size() >= 8 && heapCuts.size() <= 45,
                    "Expected ~2KB avg chunks on 40KB input, got " + heapCuts.size());
        } finally {
            heap.release();
            direct.release();
        }

        // 端到端 FastCDC 缓存命中测试：原块 -> 单字节局部修改 -> 中间插入 17 字节导致后续全偏移 -> 原始块全命中
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC)
                .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT);

        List<int[]> largeEvents = new ArrayList<>(); // [chunkCount, hitChunks, storeChunks, wireBytes]
        TrafficObserver observer = new TrafficObserver() {
            @Override
            public void onS2cLargePacket(long rawBytes, long wireBytes, int chunkCount,
                                         int hitChunks, int storeChunks, int evictedSlots) {
                largeEvents.add(new int[]{chunkCount, hitChunks, storeChunks, (int) wireBytes});
            }
        };

        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg, observer);
        NetOptFrameDecoder decoder = new NetOptFrameDecoder(cfg, false);
        EmbeddedChannel enc = new EmbeddedChannel(encoder);
        EmbeddedChannel dec = new EmbeddedChannel(decoder);
        enc.freezeTime();

        try {
            // 1. 首次发送 40 KB 原始区块（全部 STORE）
            sendLargeAndVerify(enc, dec, sample);
            int[] first = largeEvents.get(0);
            assertEquals(0, first[1], "First packet should have 0 hits");
            assertTrue(first[2] >= 8, "First packet should store multiple CDC chunks");

            // 2. 模拟单方块修改（翻转中间 1 个字节）
            byte[] singleBitEdit = Arrays.copyOf(sample, sample.length);
            singleBitEdit[sample.length / 2] ^= 0x5A;
            sendLargeAndVerify(enc, dec, singleBitEdit);
            int[] edited = largeEvents.get(1);
            double editedHitRatio = (double) edited[1] / edited[0];
            assertTrue(editedHitRatio > 0.75,
                    "Single-byte edit must preserve >75% CDC chunk hits, actual=" + editedHitRatio);

            // 3. 模拟区块中间插入 17 字节导致后半段全部偏移（固定分块会 0% 命中，FastCDC 仍应高命中！）
            byte[] shifted = new byte[sample.length + 17];
            int insertAt = sample.length / 2;
            System.arraycopy(sample, 0, shifted, 0, insertAt);
            for (int i = 0; i < 17; i++) {
                shifted[insertAt + i] = (byte) (0xA0 + i);
            }
            System.arraycopy(sample, insertAt, shifted, insertAt + 17, sample.length - insertAt);
            sendLargeAndVerify(enc, dec, shifted);
            int[] shiftedStats = largeEvents.get(2);
            double shiftedHitRatio = (double) shiftedStats[1] / shiftedStats[0];
            assertTrue(shiftedHitRatio > 0.70,
                    "Inserted-bytes shifted-offset edit must still achieve >70% CDC hits, actual=" + shiftedHitRatio);

            // 4. 再次发送完全相同的原始区块（100% 命中，token 流 < 48 B 时免压直发且不破坏 largeZstd 状态）
            enc.writeOneOutbound(Unpooled.wrappedBuffer(sample));
            ByteBuf allHitWire = enc.readOutbound();
            assertNotNull(allHitWire);
            ByteBuf dup = allHitWire.duplicate();
            VarIntCodec.read(dup);
            byte allHitFlags = dup.readByte();
            assertNotEquals(0, allHitFlags & NetOptConstants.FLAG_LARGE_FRAME);
            assertNotEquals(0, allHitFlags & NetOptConstants.FLAG_CACHE_TAGGED);
            assertEquals(0, allHitFlags & NetOptConstants.FLAG_COMPRESSED,
                    "Tiny all-hit token stream (< 48 B) must skip largeZstd compression");
            assertTrue(allHitWire.readableBytes() < 48);

            assertTrue(dec.writeInbound(allHitWire));
            assertBytesEqual(sample, dec.readInbound());

            // 5. 全命中免压帧之后继续发送需要 largeZstd 压缩的新大包，验证 largeZstd 流状态完好
            byte[] afterAllHit = new byte[24 * 1024];
            new Random(7777L).nextBytes(afterAllHit);
            sendLargeAndVerify(enc, dec, afterAllHit);

            // 验证双端缓存账本严格一致
            assertEquals(encoder.sessionCacheUsedBytes(), decoder.sessionCacheUsedBytes());
            assertEquals(encoder.sessionCacheEntryCount(), decoder.sessionCacheEntryCount());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void resetWindowResetsBothSmallAndLargeZstdStreamsWhilePreservingCdcCache() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC)
                .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT);

        AtomicInteger largeHits = new AtomicInteger();
        TrafficObserver obs = new TrafficObserver() {
            @Override
            public void onS2cLargePacket(long rawBytes, long wireBytes, int chunkCount,
                                         int hitChunks, int storeChunks, int evictedSlots) {
                largeHits.addAndGet(hitChunks);
            }
        };

        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg, obs);
        NetOptFrameDecoder decoder = new NetOptFrameDecoder(cfg, false);
        EmbeddedChannel enc = new EmbeddedChannel(encoder);
        EmbeddedChannel dec = new EmbeddedChannel(decoder);
        enc.freezeTime();

        try {
            byte[] smallBefore = ("serverA-small-" + "XYZ".repeat(40)).getBytes(StandardCharsets.UTF_8);
            byte[] largeBefore = new byte[20 * 1024];
            new Random(111L).nextBytes(largeBefore);

            enc.writeOneOutbound(Unpooled.wrappedBuffer(smallBefore));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(largeBefore));
            drainToDecoder(enc, dec);
            assertBytesEqual(smallBefore, dec.readInbound());
            assertBytesEqual(largeBefore, dec.readInbound());
            int entriesBeforeReset = encoder.sessionCacheEntryCount();
            assertTrue(entriesBeforeReset > 0);

            // 切服重置窗口
            enc.writeOutbound(NetOptSignal.RESET_WINDOW);
            drainToDecoder(enc, dec);
            assertEquals(entriesBeforeReset, encoder.sessionCacheEntryCount());
            assertEquals(entriesBeforeReset, decoder.sessionCacheEntryCount());

            // 重置后同时发送新的小包、新大包以及旧大包（验证双流重启正常 + CDC 缓存立即命中）
            byte[] smallAfter = ("serverB-small-" + "ABC".repeat(40)).getBytes(StandardCharsets.UTF_8);
            byte[] largeNew = new byte[18 * 1024];
            new Random(222L).nextBytes(largeNew);

            enc.writeOneOutbound(Unpooled.wrappedBuffer(smallAfter));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(largeNew));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(largeBefore));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            drainToDecoder(enc, dec);

            assertBytesEqual(smallAfter, dec.readInbound());
            assertBytesEqual(largeNew, dec.readInbound());
            assertBytesEqual(largeBefore, dec.readInbound());
            assertNull(dec.readInbound());
            assertTrue(largeHits.get() >= entriesBeforeReset,
                    "Replaying pre-switch large packet must hit preserved CDC cache");
            assertEquals(encoder.sessionCacheUsedBytes(), decoder.sessionCacheUsedBytes());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void largeFrameWholePacketCacheAndNoCacheModesWork() {
        // 1. large split + whole-packet cache (cdcEnabled=false)
        NetOptCodecConfig wholeCfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT)
                .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT.withCdcEnabled(false));
        EmbeddedChannel enc1 = new EmbeddedChannel(new NetOptBatchZstdEncoder(wholeCfg));
        EmbeddedChannel dec1 = new EmbeddedChannel(new NetOptFrameDecoder(wholeCfg, false));
        enc1.freezeTime();
        try {
            byte[] pkt = new byte[16 * 1024];
            new Random(303L).nextBytes(pkt);
            sendLargeAndVerify(enc1, dec1, pkt);
            sendLargeAndVerify(enc1, dec1, pkt);
        } finally {
            enc1.finishAndReleaseAll();
            dec1.finishAndReleaseAll();
        }

        // 2. large split without session cache (only split Zstd streams)
        NetOptCodecConfig noCacheCfg = NetOptCodecConfig.defaultS2c(true, true)
                .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT.withCdcEnabled(false));
        EmbeddedChannel enc2 = new EmbeddedChannel(new NetOptBatchZstdEncoder(noCacheCfg));
        EmbeddedChannel dec2 = new EmbeddedChannel(new NetOptFrameDecoder(noCacheCfg, false));
        enc2.freezeTime();
        try {
            byte[] pkt = new byte[16 * 1024];
            new Random(404L).nextBytes(pkt);
            sendLargeAndVerify(enc2, dec2, pkt);
        } finally {
            enc2.finishAndReleaseAll();
            dec2.finishAndReleaseAll();
        }
    }

    @Test
    void decoderFailsClosedOnCorruptedLargeFramesInvalidSlotsOversizeAndUnexpectedFlags() {
        NetOptCodecConfig.SessionCacheConfig tinyCache = NetOptCodecConfig.SessionCacheConfig.of(4, 16 * 1024, 256, 8192);
        NetOptCodecConfig v3Cfg = NetOptCodecConfig.defaultS2c(false, true, tinyCache)
                .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT);

        // 1. Unexpected FLAG_LARGE_FRAME when largePacket disabled (v1/v2 client)
        NetOptCodecConfig v2Cfg = NetOptCodecConfig.defaultS2c(false, true, tinyCache);
        assertCorruptFrame(v2Cfg, false, NetOptConstants.FLAG_LARGE_FRAME, new byte[]{1, 2, 3});

        // 2. Unexpected FLAG_LARGE_FRAME on C2S direction
        assertCorruptFrame(v3Cfg, true, NetOptConstants.FLAG_LARGE_FRAME, new byte[]{1, 2, 3});

        // 3. Invalid REF to empty slot in compact large token stream
        ByteBuf emptyRef = Unpooled.buffer();
        VarIntCodec.write(emptyRef, (1 << 2) | NetOptConstants.LARGE_TOKEN_REF);
        assertCorruptFrame(v3Cfg, false,
                (byte) (NetOptConstants.FLAG_LARGE_FRAME | NetOptConstants.FLAG_CACHE_TAGGED),
                toByteArrayAndRelease(emptyRef));

        // 4. Out-of-bounds slot in compact large token stream
        ByteBuf badSlot = Unpooled.buffer();
        VarIntCodec.write(badSlot, (99 << 2) | NetOptConstants.LARGE_TOKEN_REF);
        assertCorruptFrame(v3Cfg, false,
                (byte) (NetOptConstants.FLAG_LARGE_FRAME | NetOptConstants.FLAG_CACHE_TAGGED),
                toByteArrayAndRelease(badSlot));

        // 5. Non-zero slot in LARGE_TOKEN_PLAIN
        ByteBuf badPlain = Unpooled.buffer();
        VarIntCodec.write(badPlain, (2 << 2) | NetOptConstants.LARGE_TOKEN_PLAIN);
        VarIntCodec.write(badPlain, 2);
        badPlain.writeBytes(new byte[]{1, 2});
        assertCorruptFrame(v3Cfg, false,
                (byte) (NetOptConstants.FLAG_LARGE_FRAME | NetOptConstants.FLAG_CACHE_TAGGED),
                toByteArrayAndRelease(badPlain));

        // 6. Truncated length in LARGE_TOKEN_STORE
        ByteBuf truncatedStore = Unpooled.buffer();
        VarIntCodec.write(truncatedStore, (0 << 2) | NetOptConstants.LARGE_TOKEN_STORE);
        VarIntCodec.write(truncatedStore, 500);
        truncatedStore.writeBytes(new byte[]{1, 2, 3});
        assertCorruptFrame(v3Cfg, false,
                (byte) (NetOptConstants.FLAG_LARGE_FRAME | NetOptConstants.FLAG_CACHE_TAGGED),
                toByteArrayAndRelease(truncatedStore));

        // 7. Reconstructed frame exceeds maxFrameBytes
        NetOptCodecConfig smallMaxFrame = new NetOptCodecConfig(
                false, true, 20, 3, 3, 48, 256, 1024, 4096, 8, Integer.MAX_VALUE,
                2048, 4096, false, tinyCache, NetOptCodecConfig.LargePacketConfig.DEFAULT,
                NetOptCodecConfig.AdaptiveFlushConfig.DISABLED, false);
        ByteBuf oversizeTokens = Unpooled.buffer();
        // Store 1500 B into slot 0, then REF slot 0 twice -> 3000 B > maxFrameBytes(2048)
        VarIntCodec.write(oversizeTokens, (0 << 2) | NetOptConstants.LARGE_TOKEN_STORE);
        VarIntCodec.write(oversizeTokens, 1500);
        oversizeTokens.writeZero(1500);
        VarIntCodec.write(oversizeTokens, (0 << 2) | NetOptConstants.LARGE_TOKEN_REF);
        assertCorruptFrame(smallMaxFrame, false,
                (byte) (NetOptConstants.FLAG_LARGE_FRAME | NetOptConstants.FLAG_CACHE_TAGGED),
                toByteArrayAndRelease(oversizeTokens));
    }

    @Test
    void v3NegotiationRoundTripAndBackwardCompatibilityWithV1AndV2Clients() {
        var cacheCfg = NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC;
        var largeCfg = NetOptCodecConfig.LargePacketConfig.DEFAULT.withWindowLog(21);

        // v3 NegotiatePayload：首条 negotiate_v1 严格保持 6 字节 v1 线缆长度，完整扩展参数通过 params_v2 交换
        NegotiatePayload v3Neg = NegotiatePayload.create(true, 20, 65536, cacheCfg, largeCfg);
        assertEquals(NetOptConstants.CAP_ALL, v3Neg.caps());
        assertTrue(v3Neg.supportsLargeSplit());
        assertTrue(v3Neg.supportsCdcCache());
        assertTrue(v3Neg.supportsExtParams());
        assertEquals((byte) 21, v3Neg.largeWindowLog());
        byte[] wireV1 = v3Neg.toBytes();
        assertEquals(6, wireV1.length, "v3 negotiate_v1 must keep 6-byte v1 length for old client compatibility");

        NegotiatePayload v3DecodedV1 = NegotiatePayload.fromBytes(wireV1);
        assertEquals(v3Neg.caps(), v3DecodedV1.caps());
        assertEquals(v3Neg.windowLog(), v3DecodedV1.windowLog());
        assertEquals(v3Neg.maxBatchBytes(), v3DecodedV1.maxBatchBytes());

        // 版本化 params_v2 载荷精确承载自定义 largeWindowLog=21 与 DEFAULT_CDC 缓存参数
        NegotiateParamsPayload paramsV2 = new NegotiateParamsPayload(
                NetOptConstants.PROTOCOL_VERSION,
                v3Neg.caps(),
                cacheCfg,
                v3Neg.largeWindowLog()
        );
        NegotiateParamsPayload paramsDecoded = NegotiateParamsPayload.fromBytes(paramsV2.toBytes());
        assertEquals(paramsV2, paramsDecoded);
        assertEquals(cacheCfg, paramsDecoded.sessionCache());
        assertEquals((byte) 21, paramsDecoded.largeWindowLog());

        // CAP_CDC_CACHE must be cleared if CAP_LARGE_SPLIT or CAP_SESSION_CACHE is absent
        NegotiatePayload noLarge = new NegotiatePayload(
                1, (byte) (NetOptConstants.CAP_V2_ALL | NetOptConstants.CAP_CDC_CACHE), (byte) 20, 65536, cacheCfg, (byte) 20);
        assertFalse(noLarge.supportsCdcCache());
        assertEquals(0, noLarge.caps() & NetOptConstants.CAP_CDC_CACHE);

        NegotiatePayload noCache = new NegotiatePayload(
                1, (byte) (NetOptConstants.CAP_V1_ALL | NetOptConstants.CAP_LARGE_SPLIT | NetOptConstants.CAP_CDC_CACHE),
                (byte) 20, 65536, NetOptCodecConfig.SessionCacheConfig.DISABLED, (byte) 21);
        assertTrue(noCache.supportsLargeSplit());
        assertFalse(noCache.supportsCdcCache());
        assertEquals(0, noCache.caps() & NetOptConstants.CAP_CDC_CACHE);

        // v3 AckPayload helpers
        AckPayload v3Ack = new AckPayload(NetOptConstants.PROTOCOL_VERSION, NetOptConstants.CAP_ALL, 16384, 32 * 1024 * 1024);
        AckPayload v3AckDecoded = AckPayload.fromBytes(v3Ack.toBytes());
        assertTrue(v3AckDecoded.supportsLargeSplit());
        assertTrue(v3AckDecoded.supportsCdcCache());
        assertTrue(v3AckDecoded.supportsExtParams());

        // v3 server negotiating with legacy v2 (cff4468) client (no CAP_LARGE_SPLIT, no CAP_EXT_PARAMS) cleanly falls back to v2
        NetOptCodecConfig serverBase = NetOptCodecConfig.defaultS2c(true, true, cacheCfg).withLargePacket(largeCfg);
        byte v2Caps = (byte) (v3Neg.caps() & NetOptConstants.CAP_V2_ALL);
        var legacyV2Cache = cacheCfg.intersectLegacyV2Client(2048, 32 * 1024 * 1024);
        NetOptCodecConfig serverV2 = serverBase.withNegotiated(v2Caps, v3Neg.windowLog(), v3Neg.maxBatchBytes(), legacyV2Cache, v3Neg.largeWindowLog());
        NetOptCodecConfig clientV2 = NetOptCodecConfig.fromNegotiatedCaps(v2Caps, v3Neg.windowLog(), v3Neg.maxBatchBytes(), legacyV2Cache, v3Neg.largeWindowLog());
        assertFalse(serverV2.largePacket().enabled());
        assertFalse(clientV2.largePacket().enabled());
        assertTrue(serverV2.sessionCache().enabled());
        assertTrue(clientV2.sessionCache().enabled());
        assertEquals(2048, serverV2.sessionCache().maxSlots());

        // v3 server negotiating with v3 client (via params_v2) enables largeWindowLog=21 on both sides
        NetOptCodecConfig serverV3 = serverBase.withNegotiated(
                NetOptConstants.CAP_ALL, v3DecodedV1.windowLog(), v3DecodedV1.maxBatchBytes(), paramsDecoded.sessionCache(), paramsDecoded.largeWindowLog());
        NetOptCodecConfig clientV3 = NetOptCodecConfig.fromNegotiatedCaps(
                NetOptConstants.CAP_ALL, v3DecodedV1.windowLog(), v3DecodedV1.maxBatchBytes(), paramsDecoded.sessionCache(), paramsDecoded.largeWindowLog());
        assertTrue(serverV3.largePacket().enabled());
        assertTrue(clientV3.largePacket().enabled());
        assertEquals(21, serverV3.largePacket().windowLog());
        assertEquals(21, clientV3.largePacket().windowLog());
        assertTrue(serverV3.largePacket().cdcEnabled());
        assertTrue(clientV3.largePacket().cdcEnabled());
    }

    private static List<Integer> collectCuts(FastCdcChunker chunker, ByteBuf buf) {
        List<Integer> cuts = new ArrayList<>();
        int pos = buf.readerIndex();
        int end = buf.writerIndex();
        while (pos < end) {
            int cut = chunker.nextCut(buf, pos, end);
            assertTrue(cut > pos && cut <= end);
            cuts.add(cut);
            pos = cut;
        }
        return cuts;
    }

    private static void sendLargeAndVerify(EmbeddedChannel enc, EmbeddedChannel dec, byte[] pkt) {
        enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
        drainToDecoder(enc, dec);
        assertBytesEqual(pkt, dec.readInbound());
        assertNull(dec.readInbound());
    }

    private static void drainToDecoder(EmbeddedChannel enc, EmbeddedChannel dec) {
        ByteBuf wire;
        while ((wire = enc.readOutbound()) != null) {
            dec.writeInbound(wire);
        }
    }

    private static void assertCorruptFrame(NetOptCodecConfig cfg, boolean c2s, byte flags, byte[] body) {
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, c2s));
        try {
            ByteBuf frame = Unpooled.buffer(1 + 5 + body.length);
            VarIntCodec.write(frame, 1 + body.length);
            frame.writeByte(flags);
            frame.writeBytes(body);
            assertThrows(CorruptedFrameException.class, () -> dec.writeInbound(frame));
        } finally {
            try {
                dec.finishAndReleaseAll();
            } catch (CorruptedFrameException ignored) {
                // Expected leftover bytes on fail-closed
            }
        }
    }

    private static byte[] toByteArrayAndRelease(ByteBuf buf) {
        try {
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        } finally {
            buf.release();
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
