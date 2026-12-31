package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.cache.PacketHash128;
import pwt.netopt.core.cache.SessionCacheReceiver;
import pwt.netopt.core.cache.SessionCacheSender;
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

class SessionCacheTest {

    @Test
    void packetHash128IsDeterministicAcrossBufferTypesAndSensitiveToSingleBitFlip() {
        byte[] data = randomBytes(12_345, 777L);
        PacketHash128.CacheKey fromArray = PacketHash128.hash(data);

        ByteBuf heap = Unpooled.copiedBuffer(data);
        ByteBuf direct = Unpooled.directBuffer(data.length);
        direct.writeBytes(data);
        ByteBuf padded = Unpooled.buffer(data.length + 17);
        padded.writeZero(11);
        padded.writeBytes(data);
        padded.writeZero(6);
        padded.readerIndex(11).writerIndex(11 + data.length);

        CompositeByteBuf composite = Unpooled.compositeBuffer();
        composite.addComponents(true,
                Unpooled.copiedBuffer(data, 0, 4096),
                Unpooled.copiedBuffer(data, 4096, 4096),
                Unpooled.copiedBuffer(data, 8192, data.length - 8192));

        try {
            assertEquals(fromArray, PacketHash128.hash(heap));
            assertEquals(0, heap.readerIndex(), "hash must not mutate heap readerIndex");

            assertEquals(fromArray, PacketHash128.hash(direct));
            assertEquals(0, direct.readerIndex(), "hash must not mutate direct readerIndex");

            assertEquals(fromArray, PacketHash128.hash(padded));
            assertEquals(11, padded.readerIndex(), "hash must not mutate sliced readerIndex");

            assertEquals(fromArray, PacketHash128.hash(composite));
            assertEquals(0, composite.readerIndex(), "hash must not mutate composite readerIndex");

            // 任意位置 1 bit 翻转必须产生不同 CacheKey
            for (int pos : new int[]{0, 1, 4095, 4096, data.length / 2, data.length - 1}) {
                byte[] mutated = Arrays.copyOf(data, data.length);
                mutated[pos] ^= 0x01;
                assertNotEquals(fromArray, PacketHash128.hash(mutated),
                        "1-bit flip at offset " + pos + " must change CacheKey");
            }
        } finally {
            heap.release();
            direct.release();
            padded.release();
            composite.release();
        }
    }

    @Test
    void duplicateLargePacketsOver4KBAndOver64KBHitCacheAsTinyRefsAndKeepRawStatsAccurate() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT);

        AtomicLong observedRaw = new AtomicLong();
        AtomicLong observedWire = new AtomicLong();
        AtomicInteger observedPkts = new AtomicInteger();
        AtomicInteger cacheHits = new AtomicInteger();
        AtomicInteger cacheMisses = new AtomicInteger();
        AtomicLong cacheHitBytes = new AtomicLong();

        TrafficObserver observer = new TrafficObserver() {
            @Override
            public void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int frameCount) {
                observedRaw.addAndGet(rawBytes);
                observedWire.addAndGet(wireBytes);
                observedPkts.addAndGet(packetCount);
            }

            @Override
            public void onS2cCacheEvent(long rawBytes, boolean hit) {
                if (hit) {
                    cacheHits.incrementAndGet();
                    cacheHitBytes.addAndGet(rawBytes);
                } else {
                    cacheMisses.incrementAndGet();
                }
            }
        };

        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg, observer);
        NetOptFrameDecoder decoder = new NetOptFrameDecoder(cfg, false);
        EmbeddedChannel enc = new EmbeddedChannel(encoder);
        EmbeddedChannel dec = new EmbeddedChannel(decoder);
        enc.freezeTime();

        try {
            byte[] mediumChunk = randomBytes(16 * 1024, 1001L); // > 4 KB, <= 64 KB (batch path)
            byte[] hugeChunk = randomBytes(96 * 1024, 1002L);   // > 64 KB (writeSingleDirect path)

            // 第 1 次发送 16 KB（MISS -> STORE）
            enc.writeOneOutbound(Unpooled.wrappedBuffer(mediumChunk));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf storeMediumWire = enc.readOutbound();
            assertNotNull(storeMediumWire);
            int storeMediumWireBytes = storeMediumWire.readableBytes();
            assertHasFlag(storeMediumWire, NetOptConstants.FLAG_CACHE_TAGGED);
            assertTrue(dec.writeInbound(storeMediumWire));
            assertBytesEqual(mediumChunk, dec.readInbound());

            // 第 2 次发送相同 16 KB（HIT -> REF，线缆帧仅 4 B！）
            enc.writeOneOutbound(Unpooled.wrappedBuffer(mediumChunk));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf refMediumWire = enc.readOutbound();
            assertNotNull(refMediumWire);
            int refMediumWireBytes = refMediumWire.readableBytes();
            assertTrue(refMediumWireBytes <= 6, "REF frame for 16 KB chunk must be tiny, got " + refMediumWireBytes);
            assertTrue(refMediumWireBytes < storeMediumWireBytes / 100);
            assertHasFlag(refMediumWire, NetOptConstants.FLAG_CACHE_TAGGED);
            assertTrue(dec.writeInbound(refMediumWire));
            assertBytesEqual(mediumChunk, dec.readInbound());

            // 第 1 次发送 96 KB 超大包（走 writeSingleDirect -> STORE）
            enc.writeOneOutbound(Unpooled.wrappedBuffer(hugeChunk));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf storeHugeWire = enc.readOutbound();
            assertNotNull(storeHugeWire);
            assertHasFlag(storeHugeWire, NetOptConstants.FLAG_CACHE_TAGGED);
            assertTrue(dec.writeInbound(storeHugeWire));
            assertBytesEqual(hugeChunk, dec.readInbound());

            // 第 2 次发送相同 96 KB 超大包（HIT -> REF，压缩为 4 B 帧！）
            enc.writeOneOutbound(Unpooled.wrappedBuffer(hugeChunk));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf refHugeWire = enc.readOutbound();
            assertNotNull(refHugeWire);
            int refHugeWireBytes = refHugeWire.readableBytes();
            assertTrue(refHugeWireBytes <= 6, "REF frame for 96 KB chunk must be tiny, got " + refHugeWireBytes);
            assertTrue(dec.writeInbound(refHugeWire));
            assertBytesEqual(hugeChunk, dec.readInbound());
            assertNull(dec.readInbound());

            // 校验统计口径：rawBytes 必须仍按原包未压缩字节累计，不能因 REF 变小而失真
            long expectedRaw = 2L * mediumChunk.length + 2L * hugeChunk.length;
            assertEquals(expectedRaw, observedRaw.get());
            assertEquals(4, observedPkts.get());
            assertEquals(2, cacheMisses.get());
            assertEquals(2, cacheHits.get());
            assertEquals((long) mediumChunk.length + hugeChunk.length, cacheHitBytes.get());
            assertTrue(observedWire.get() < expectedRaw);

            // 双端缓存账本严格一致
            assertEquals(mediumChunk.length + hugeChunk.length, encoder.sessionCacheUsedBytes());
            assertEquals(encoder.sessionCacheUsedBytes(), decoder.sessionCacheUsedBytes());
            assertEquals(2, encoder.sessionCacheEntryCount());
            assertEquals(2, decoder.sessionCacheEntryCount());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void singleByteModificationAlwaysMissesAndRestoresExactBytes() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT);
        AtomicInteger hits = new AtomicInteger();
        AtomicInteger misses = new AtomicInteger();
        TrafficObserver obs = new TrafficObserver() {
            @Override
            public void onS2cCacheEvent(long rawBytes, boolean hit) {
                if (hit) hits.incrementAndGet();
                else misses.incrementAndGet();
            }
        };

        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg, obs));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        enc.freezeTime();

        try {
            byte[] original = randomBytes(8192, 2026L);
            byte[] flippedFirst = Arrays.copyOf(original, original.length);
            flippedFirst[0] ^= 0x01;
            byte[] flippedMid = Arrays.copyOf(original, original.length);
            flippedMid[4096] ^= 0x80;
            byte[] flippedLast = Arrays.copyOf(original, original.length);
            flippedLast[original.length - 1] ^= 0x04;

            List<byte[]> sequence = List.of(original, flippedFirst, flippedMid, flippedLast, original, flippedMid);
            for (byte[] pkt : sequence) {
                enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
                enc.writeOutbound(NetOptSignal.FLUSH_NOW);
                drainEncoderToDecoder(enc, dec);
            }

            for (byte[] expected : sequence) {
                assertBytesEqual(expected, dec.readInbound());
            }
            assertNull(dec.readInbound());

            assertEquals(4, misses.get(), "4 distinct variants (differing by 1 bit) must all miss and STORE");
            assertEquals(2, hits.get(), "Replaying original and flippedMid must hit");
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void lruEvictionOnMaxSlotsAndMaxCacheBytesKeepsBothLedgersStrictlyAligned() {
        // 1. 超过 maxSlots 触发 LRU 淘汰与槽位覆写（验证 accessOrder 刷新）
        var slotLimited = NetOptCodecConfig.SessionCacheConfig.of(3, 128 * 1024, 4096, 64 * 1024);
        NetOptCodecConfig slotCfg = NetOptCodecConfig.defaultS2c(true, true, slotLimited);
        NetOptBatchZstdEncoder encHandler1 = new NetOptBatchZstdEncoder(slotCfg);
        NetOptFrameDecoder decHandler1 = new NetOptFrameDecoder(slotCfg, false);
        EmbeddedChannel enc1 = new EmbeddedChannel(encHandler1);
        EmbeddedChannel dec1 = new EmbeddedChannel(decHandler1);
        enc1.freezeTime();

        try {
            byte[] p0 = randomBytes(5000, 1L);
            byte[] p1 = randomBytes(6000, 2L);
            byte[] p2 = randomBytes(7000, 3L);
            byte[] p3 = randomBytes(5500, 4L);

            // 填充 3 槽：p0(slot0), p1(slot1), p2(slot2)
            sendAndVerify(enc1, dec1, p0);
            sendAndVerify(enc1, dec1, p1);
            sendAndVerify(enc1, dec1, p2);
            assertEquals(18_000, encHandler1.sessionCacheUsedBytes());
            assertEquals(encHandler1.sessionCacheUsedBytes(), decHandler1.sessionCacheUsedBytes());

            // 命中 p0 刷新其 LRU 顺序 -> 现在最老的是 p1(slot1)
            sendAndVerify(enc1, dec1, p0);
            assertEquals(18_000, encHandler1.sessionCacheUsedBytes());
            assertEquals(18_000, decHandler1.sessionCacheUsedBytes());

            // 插入 p3 -> 淘汰最老的 p1(6000 B) 并覆写其槽位 -> 总字节 18000 - 6000 + 5500 = 17500 B
            sendAndVerify(enc1, dec1, p3);
            assertEquals(17_500, encHandler1.sessionCacheUsedBytes());
            assertEquals(encHandler1.sessionCacheUsedBytes(), decHandler1.sessionCacheUsedBytes());
            assertEquals(3, encHandler1.sessionCacheEntryCount());
            assertEquals(3, decHandler1.sessionCacheEntryCount());

            // p0、p2、p3 均仍可无损回放，重新发送 p1 也能再次正常存储与校验
            sendAndVerify(enc1, dec1, p0);
            sendAndVerify(enc1, dec1, p2);
            sendAndVerify(enc1, dec1, p3);
            sendAndVerify(enc1, dec1, p1);
            assertEquals(encHandler1.sessionCacheUsedBytes(), decHandler1.sessionCacheUsedBytes());
            assertEquals(encHandler1.sessionCacheEntryCount(), decHandler1.sessionCacheEntryCount());
        } finally {
            enc1.finishAndReleaseAll();
            dec1.finishAndReleaseAll();
        }

        // 2. 超过 maxCacheBytes 触发单槽与多槽淘汰（大包挤占多个较小旧槽位），验证双端字节账本每步严格一致
        var byteLimited = NetOptCodecConfig.SessionCacheConfig.of(16, 20 * 1024, 4096, 20 * 1024);
        NetOptCodecConfig byteCfg = NetOptCodecConfig.defaultS2c(true, true, byteLimited);
        NetOptBatchZstdEncoder encHandler2 = new NetOptBatchZstdEncoder(byteCfg);
        NetOptFrameDecoder decHandler2 = new NetOptFrameDecoder(byteCfg, false);
        EmbeddedChannel enc2 = new EmbeddedChannel(encHandler2);
        EmbeddedChannel dec2 = new EmbeddedChannel(decHandler2);
        enc2.freezeTime();

        try {
            byte[] a = randomBytes(6 * 1024, 11L);
            byte[] b = randomBytes(6 * 1024, 12L);
            byte[] c = randomBytes(6 * 1024, 13L); // 合计 18 KB <= 20 KB
            byte[] big = randomBytes(12 * 1024, 14L); // 需要同时淘汰 a + b 才能容纳 (18 - 6 - 6 + 12 = 18 KB <= 20 KB)
            byte[] d = randomBytes(5 * 1024, 15L); // 需要淘汰 c (18 - 6 + 5 = 17 KB <= 20 KB)
            byte[] hugeMax = randomBytes(19 * 1024, 16L); // 需要清空全部旧槽后存入 19 KB

            for (byte[] pkt : List.of(a, b, c, big, big, d, hugeMax, hugeMax, a, b)) {
                sendAndVerify(enc2, dec2, pkt);
                assertTrue(encHandler2.sessionCacheUsedBytes() <= byteLimited.maxCacheBytes(),
                        "Sender usedBytes must never exceed maxCacheBytes");
                assertTrue(decHandler2.sessionCacheUsedBytes() <= byteLimited.maxCacheBytes(),
                        "Receiver usedBytes must never exceed maxCacheBytes");
                assertEquals(encHandler2.sessionCacheUsedBytes(), decHandler2.sessionCacheUsedBytes(),
                        "Sender and receiver usedBytes must stay strictly aligned");
                assertEquals(encHandler2.sessionCacheEntryCount(), decHandler2.sessionCacheEntryCount(),
                        "Sender and receiver entryCount must stay strictly aligned");
            }
        } finally {
            enc2.finishAndReleaseAll();
            dec2.finishAndReleaseAll();
        }

        // 3. 超大单包（> 64 KB 走 writeSingleDirectTagged 分支）触发多槽驱逐时，双端账本与包体还原同样严格一致
        var directEvictCache = NetOptCodecConfig.SessionCacheConfig.of(8, 120 * 1024, 4096, 120 * 1024);
        NetOptCodecConfig directEvictCfg = NetOptCodecConfig.defaultS2c(true, true, directEvictCache);
        NetOptBatchZstdEncoder encHandler3 = new NetOptBatchZstdEncoder(directEvictCfg);
        NetOptFrameDecoder decHandler3 = new NetOptFrameDecoder(directEvictCfg, false);
        EmbeddedChannel enc3 = new EmbeddedChannel(encHandler3);
        EmbeddedChannel dec3 = new EmbeddedChannel(decHandler3);
        enc3.freezeTime();

        try {
            byte[] c1 = randomBytes(36 * 1024, 21L);
            byte[] c2 = randomBytes(36 * 1024, 22L);
            byte[] c3 = randomBytes(36 * 1024, 23L); // 108 KB <= 120 KB
            byte[] huge96k = randomBytes(96 * 1024, 24L); // > 64 KB，走 writeSingleDirectTagged 且必须同时驱逐 3 个旧槽位

            for (byte[] pkt : List.of(c1, c2, c3, huge96k, huge96k, c1)) {
                sendAndVerify(enc3, dec3, pkt);
                assertTrue(encHandler3.sessionCacheUsedBytes() <= directEvictCache.maxCacheBytes());
                assertTrue(decHandler3.sessionCacheUsedBytes() <= directEvictCache.maxCacheBytes());
                assertEquals(encHandler3.sessionCacheUsedBytes(), decHandler3.sessionCacheUsedBytes());
                assertEquals(encHandler3.sessionCacheEntryCount(), decHandler3.sessionCacheEntryCount());
            }
        } finally {
            enc3.finishAndReleaseAll();
            dec3.finishAndReleaseAll();
        }
    }

    @Test
    void bundleWithMixedPlainStoreAndHugeRefPreservesOrderAndAtomicity() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT);
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        enc.freezeTime();

        try {
            // 预先缓存一个 80 KB 超大包和一个 10 KB 大包
            byte[] hugeCached = randomBytes(80 * 1024, 301L);
            byte[] mediumCached = randomBytes(10 * 1024, 302L);
            sendAndVerify(enc, dec, hugeCached);
            sendAndVerify(enc, dec, mediumCached);

            byte[] small1 = "bundle-small-1".getBytes(StandardCharsets.UTF_8);
            byte[] freshLarge = randomBytes(12 * 1024, 303L); // 新 STORE，会推高缓冲超过 16KB 软阈值
            byte[] freshLarge2 = randomBytes(12 * 1024, 304L);
            byte[] small2 = "bundle-small-2".getBytes(StandardCharsets.UTF_8);

            // Bundle 内混入 PLAIN + 80KB REF + 新 STORE + 10KB REF + 新 STORE + PLAIN
            enc.writeOutbound(NetOptSignal.BUNDLE_START);
            enc.writeOneOutbound(Unpooled.wrappedBuffer(small1));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(hugeCached));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(freshLarge));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(mediumCached));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(freshLarge2));
            enc.writeOneOutbound(Unpooled.wrappedBuffer(small2));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);

            assertNull(enc.readOutbound(), "Bundle must never flush mid-way even with >16KB cache-tagged entries");

            enc.writeOutbound(NetOptSignal.BUNDLE_END);
            ByteBuf bundleFrame = enc.readOutbound();
            assertNotNull(bundleFrame, "BUNDLE_END must emit the complete bundle in a single frame");
            assertNull(enc.readOutbound(), "Entire bundle should fit in 1 atomic frame");

            assertTrue(dec.writeInbound(bundleFrame));
            assertBytesEqual(small1, dec.readInbound());
            assertBytesEqual(hugeCached, dec.readInbound());
            assertBytesEqual(freshLarge, dec.readInbound());
            assertBytesEqual(mediumCached, dec.readInbound());
            assertBytesEqual(freshLarge2, dec.readInbound());
            assertBytesEqual(small2, dec.readInbound());
            assertNull(dec.readInbound());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void resetDictPreservesSessionCacheAcrossServerSwitchWhileCacheClearResetsIt() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(
                true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT);
        AtomicInteger hits = new AtomicInteger();
        TrafficObserver obs = new TrafficObserver() {
            @Override
            public void onS2cCacheEvent(long rawBytes, boolean hit) {
                if (hit) hits.incrementAndGet();
            }
        };

        NetOptBatchZstdEncoder encHandler = new NetOptBatchZstdEncoder(cfg, obs);
        NetOptFrameDecoder decHandler = new NetOptFrameDecoder(cfg, false);
        EmbeddedChannel enc = new EmbeddedChannel(encHandler);
        EmbeddedChannel dec = new EmbeddedChannel(decHandler);
        enc.freezeTime();

        try {
            byte[] lobbyChunk = randomBytes(24 * 1024, 501L);
            byte[] survivalChunk = randomBytes(72 * 1024, 502L);

            // 在 lobby 缓存区块
            sendAndVerify(enc, dec, lobbyChunk);
            assertEquals(1, encHandler.sessionCacheEntryCount());
            assertEquals(1, decHandler.sessionCacheEntryCount());

            // 切服到 survival：触发 FLAG_RESET_DICT 重置 Zstd 滑动窗口（必须保留会话缓存！）
            enc.writeOutbound(NetOptSignal.RESET_WINDOW);
            drainEncoderToDecoder(enc, dec);
            assertEquals(1, encHandler.sessionCacheEntryCount(), "RESET_WINDOW must NOT clear sender cache");
            assertEquals(1, decHandler.sessionCacheEntryCount(), "FLAG_RESET_DICT must NOT clear receiver cache");

            // 在 survival 缓存另一个区块
            sendAndVerify(enc, dec, survivalChunk);

            // 切回 lobby：再次触发 FLAG_RESET_DICT
            enc.writeOutbound(NetOptSignal.RESET_WINDOW);
            drainEncoderToDecoder(enc, dec);

            // 立刻命中之前 lobby 与 survival 的缓存（零重传）
            sendAndVerify(enc, dec, lobbyChunk);
            sendAndVerify(enc, dec, survivalChunk);
            assertEquals(2, hits.get(), "Both chunks must hit cache after cross-server RESET_WINDOW");

            // 验证 CACHE_TAG_CLEAR 显式清空双端且不向客户端下游输出任何虚假包
            encHandler.scheduleCacheClear();
            enc.runPendingTasks();
            drainEncoderToDecoder(enc, dec);
            assertNull(dec.readInbound(), "CACHE_TAG_CLEAR must not emit any packet downstream");
            assertEquals(0, encHandler.sessionCacheUsedBytes());
            assertEquals(0, decHandler.sessionCacheUsedBytes());
            assertEquals(0, decHandler.sessionCacheEntryCount());

            // 清空后重发能正常重新 STORE 并还原
            sendAndVerify(enc, dec, lobbyChunk);
            assertEquals(lobbyChunk.length, encHandler.sessionCacheUsedBytes());
            assertEquals(lobbyChunk.length, decHandler.sessionCacheUsedBytes());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void receiverAndDecoderFailClosedOnInvalidSlotEmptyRefOverflowOrUnexpectedTaggedFrame() {
        var cacheCfg = NetOptCodecConfig.SessionCacheConfig.of(4, 16 * 1024, 4096, 12 * 1024);

        // 1. 直接单元测试 SessionCacheReceiver 边界校验
        SessionCacheReceiver receiver = new SessionCacheReceiver(cacheCfg);
        ByteBuf valid = Unpooled.wrappedBuffer(randomBytes(8 * 1024, 701L));
        ByteBuf tooBigEntry = Unpooled.wrappedBuffer(randomBytes(13 * 1024, 702L));
        ByteBuf overflowTotal = Unpooled.wrappedBuffer(randomBytes(9 * 1024, 703L));
        try {
            assertThrows(CorruptedFrameException.class, () -> receiver.store(-1, valid));
            assertThrows(CorruptedFrameException.class, () -> receiver.store(4, valid));
            assertThrows(CorruptedFrameException.class, () -> receiver.store(0, tooBigEntry));
            assertThrows(CorruptedFrameException.class, () -> receiver.load(-1));
            assertThrows(CorruptedFrameException.class, () -> receiver.load(4));
            assertThrows(CorruptedFrameException.class, () -> receiver.load(0)); // 空槽位

            receiver.store(0, valid);
            assertEquals(8 * 1024, receiver.usedBytes());
            // 存入 slot 1 导致 8KB + 9KB = 17KB > 16KB -> fail-closed 且不破坏既有状态
            assertThrows(CorruptedFrameException.class, () -> receiver.store(1, overflowTotal));
            assertEquals(8 * 1024, receiver.usedBytes());
            assertEquals(1, receiver.entryCount());
        } finally {
            valid.release();
            tooBigEntry.release();
            overflowTotal.release();
        }

        // 2. 解码器收到引用空槽位的 CACHE_TAG_REF 抛出 CorruptedFrameException
        NetOptCodecConfig enabledCfg = NetOptCodecConfig.defaultS2c(false, true, cacheCfg);
        EmbeddedChannel decEmptyRef = new EmbeddedChannel(new NetOptFrameDecoder(enabledCfg, false));
        try {
            ByteBuf badRef = Unpooled.buffer();
            VarIntCodec.write(badRef, 3); // flags + tag + slotId(2)
            badRef.writeByte(NetOptConstants.FLAG_CACHE_TAGGED);
            badRef.writeByte(NetOptConstants.CACHE_TAG_REF);
            VarIntCodec.write(badRef, 2);
            assertThrows(CorruptedFrameException.class, () -> decEmptyRef.writeInbound(badRef));
        } finally {
            safeFinish(decEmptyRef);
        }

        // 3. 解码器收到越界 slotId 的 CACHE_TAG_REF 抛出 CorruptedFrameException
        EmbeddedChannel decBadSlot = new EmbeddedChannel(new NetOptFrameDecoder(enabledCfg, false));
        try {
            ByteBuf badSlot = Unpooled.buffer();
            int slotVarLen = VarIntCodec.encodedSize(99);
            VarIntCodec.write(badSlot, 1 + 1 + slotVarLen);
            badSlot.writeByte(NetOptConstants.FLAG_CACHE_TAGGED);
            badSlot.writeByte(NetOptConstants.CACHE_TAG_REF);
            VarIntCodec.write(badSlot, 99);
            assertThrows(CorruptedFrameException.class, () -> decBadSlot.writeInbound(badSlot));
        } finally {
            safeFinish(decBadSlot);
        }

        // 4. v1 解码器或 C2S 解码器收到 FLAG_CACHE_TAGGED 立即 fail-closed
        NetOptCodecConfig v1Cfg = NetOptCodecConfig.defaultS2c(false, true);
        EmbeddedChannel decV1 = new EmbeddedChannel(new NetOptFrameDecoder(v1Cfg, false));
        EmbeddedChannel decC2s = new EmbeddedChannel(new NetOptFrameDecoder(enabledCfg, true));
        try {
            ByteBuf taggedForV1 = Unpooled.buffer();
            VarIntCodec.write(taggedForV1, 3);
            taggedForV1.writeByte(NetOptConstants.FLAG_CACHE_TAGGED);
            taggedForV1.writeByte(NetOptConstants.CACHE_TAG_PLAIN);
            taggedForV1.writeByte(0x42);
            assertThrows(CorruptedFrameException.class, () -> decV1.writeInbound(taggedForV1));

            ByteBuf taggedForC2s = Unpooled.buffer();
            VarIntCodec.write(taggedForC2s, 3);
            taggedForC2s.writeByte(NetOptConstants.FLAG_CACHE_TAGGED);
            taggedForC2s.writeByte(NetOptConstants.CACHE_TAG_PLAIN);
            taggedForC2s.writeByte(0x42);
            assertThrows(CorruptedFrameException.class, () -> decC2s.writeInbound(taggedForC2s));
        } finally {
            safeFinish(decV1);
            safeFinish(decC2s);
        }
    }

    @Test
    void v1BackwardCompatibilityForNegotiationPayloadsAndWireFrames() {
        // 1. v1 NegotiatePayload（无 CAP_SESSION_CACHE）：线缆长度严格等于旧版 6 字节前缀
        NegotiatePayload v1Neg = NegotiatePayload.create(true, 20, 65536);
        assertEquals(NetOptConstants.CAP_V1_ALL, v1Neg.caps());
        assertFalse(v1Neg.supportsSessionCache());
        assertFalse(v1Neg.supportsExtParams());
        byte[] v1NegBytes = v1Neg.toBytes();
        assertEquals(6, v1NegBytes.length, "v1 negotiate_v1 must be 6 bytes");
        NegotiatePayload v1NegDecoded = NegotiatePayload.fromBytes(v1NegBytes);
        assertEquals(v1Neg, v1NegDecoded);
        assertFalse(v1NegDecoded.sessionCache().enabled());

        // 2. v2 NegotiatePayload（含 CAP_SESSION_CACHE + CAP_EXT_PARAMS）：
        //    negotiate_v1 线缆长度仍严格保持 6 字节（避免 678267f 客户端报 found 11 bytes extra），
        //    详细缓存参数改由版本化通道 pwt_netopt:params_v2（NegotiateParamsPayload）在确认对端支持后下发！
        var serverCache = NetOptCodecConfig.SessionCacheConfig.of(4096, 32 * 1024 * 1024, 256, 512 * 1024);
        NegotiatePayload v2Neg = NegotiatePayload.create(true, 20, 65536, serverCache);
        assertEquals((byte) (NetOptConstants.CAP_V2_ALL | NetOptConstants.CAP_EXT_PARAMS), v2Neg.caps());
        assertTrue(v2Neg.supportsSessionCache());
        assertTrue(v2Neg.supportsExtParams());
        byte[] v2NegBytes = v2Neg.toBytes();
        assertEquals(6, v2NegBytes.length, "negotiate_v1 with cache enabled must stay 6 bytes for 678267f compatibility");

        // 模拟 678267f 客户端严格按旧版 6 字节解码器读取：剩余可读字节必须为 0
        ByteBuf legacy678Reader = Unpooled.wrappedBuffer(v2NegBytes);
        try {
            assertEquals(NetOptConstants.PROTOCOL_VERSION, VarIntCodec.read(legacy678Reader));
            byte readCaps = legacy678Reader.readByte();
            assertEquals(NetOptConstants.CAP_V1_ALL, (byte) (readCaps & NetOptConstants.CAP_V1_ALL));
            assertEquals((byte) 20, legacy678Reader.readByte());
            assertEquals(65536, VarIntCodec.read(legacy678Reader));
            assertEquals(0, legacy678Reader.readableBytes(), "678267f decoder must see 0 extra bytes");
        } finally {
            legacy678Reader.release();
        }

        // 同时验证新版解码器仍兼容读取旧版 cff4468 服务端发出的 17 字节内联格式
        byte[] legacyCff4468Bytes = v2Neg.toLegacyInlineBytes();
        assertTrue(legacyCff4468Bytes.length > 6);
        NegotiatePayload decodedLegacyCff = NegotiatePayload.fromBytes(legacyCff4468Bytes);
        assertEquals(serverCache, decodedLegacyCff.sessionCache());

        // 验证版本化 params_v2 载荷完整往返
        NegotiateParamsPayload paramsV2 = new NegotiateParamsPayload(
                NetOptConstants.PROTOCOL_VERSION,
                v2Neg.caps(),
                serverCache,
                (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG
        );
        NegotiateParamsPayload paramsV2Decoded = NegotiateParamsPayload.fromBytes(paramsV2.toBytes());
        assertEquals(paramsV2, paramsV2Decoded);
        assertEquals(serverCache, paramsV2Decoded.sessionCache());

        // 验证与旧版 cff4468 客户端（未置位 CAP_EXT_PARAMS）协商时，服务端安全收紧到 DEFAULT 基线以内
        var legacyCffEffective = serverCache.intersectLegacyV2Client(4096, 64 * 1024 * 1024);
        assertTrue(legacyCffEffective.enabled());
        assertEquals(NetOptConstants.DEFAULT_CACHE_MAX_SLOTS, legacyCffEffective.maxSlots());
        assertEquals(NetOptConstants.DEFAULT_CACHE_MAX_BYTES, legacyCffEffective.maxCacheBytes());
        assertEquals(NetOptConstants.DEFAULT_CACHE_MIN_ENTRY_BYTES, legacyCffEffective.minEntryBytes());

        // 3. v1 AckPayload（仅 2 字节，不含 CAP_SESSION_CACHE）与 v2 AckPayload（含客户端上限 / 缺省上限）
        AckPayload v1Ack = new AckPayload(NetOptConstants.PROTOCOL_VERSION, NetOptConstants.CAP_V1_ALL);
        byte[] v1AckBytes = v1Ack.toBytes();
        assertEquals(2, v1AckBytes.length);
        AckPayload v1AckDecoded = AckPayload.fromBytes(v1AckBytes);
        assertEquals(v1Ack, v1AckDecoded);
        assertFalse(v1AckDecoded.supportsSessionCache());

        // v2 AckPayload 带显式客户端上限：双方取 min
        AckPayload v2AckLimited = new AckPayload(NetOptConstants.PROTOCOL_VERSION, NetOptConstants.CAP_ALL, 1024, 16 * 1024 * 1024);
        AckPayload v2AckLimitedDecoded = AckPayload.fromBytes(v2AckLimited.toBytes());
        assertEquals(v2AckLimited, v2AckLimitedDecoded);
        assertTrue(v2AckLimitedDecoded.supportsExtParams());
        var intersected = serverCache
                .intersectClientLimits(v2AckLimitedDecoded.maxSlots(), v2AckLimitedDecoded.maxCacheBytes());
        assertTrue(intersected.enabled());
        assertEquals(1024, intersected.maxSlots());
        assertEquals(16 * 1024 * 1024, intersected.maxCacheBytes());
        assertEquals(256, intersected.minEntryBytes());
        assertEquals(512 * 1024, intersected.maxEntryBytes());

        // v2 AckPayload 缺省客户端上限（0, 0）：取服务端下发值
        AckPayload v2AckDefault = new AckPayload(NetOptConstants.PROTOCOL_VERSION, NetOptConstants.CAP_ALL);
        AckPayload v2AckDefaultDecoded = AckPayload.fromBytes(v2AckDefault.toBytes());
        var intersectedDefault = serverCache
                .intersectClientLimits(v2AckDefaultDecoded.maxSlots(), v2AckDefaultDecoded.maxCacheBytes());
        assertEquals(serverCache, intersectedDefault);

        // 4. v2 服务端协商遇到 v1 客户端（无 CAP_SESSION_CACHE）：完全回退到纯 v1 帧（不含 FLAG_CACHE_TAGGED）
        NetOptCodecConfig v2ServerBase = NetOptCodecConfig.defaultS2c(true, true, serverCache);
        byte negotiatedCaps = (byte) (v2Neg.caps() & v1AckDecoded.acceptedCaps());
        assertEquals(NetOptConstants.CAP_V1_ALL, negotiatedCaps);
        NetOptCodecConfig serverFallbackV1 = v2ServerBase.withNegotiated(
                negotiatedCaps, v2Neg.windowLog(), v2Neg.maxBatchBytes(), serverCache);
        NetOptCodecConfig clientV1 = NetOptCodecConfig.fromNegotiatedCaps(
                negotiatedCaps, v2Neg.windowLog(), v2Neg.maxBatchBytes());

        assertFalse(serverFallbackV1.sessionCache().enabled());
        assertFalse(clientV1.sessionCache().enabled());

        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(serverFallbackV1));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(clientV1, false));
        enc.freezeTime();
        try {
            byte[] chunk = randomBytes(12 * 1024, 909L);
            enc.writeOneOutbound(Unpooled.wrappedBuffer(chunk));
            enc.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf wire = enc.readOutbound();
            assertNotNull(wire);
            ByteBuf dup = wire.duplicate();
            VarIntCodec.read(dup);
            byte flags = dup.readByte();
            assertEquals(0, flags & NetOptConstants.FLAG_CACHE_TAGGED,
                    "v1 fallback client must never receive FLAG_CACHE_TAGGED frames");
            assertTrue(dec.writeInbound(wire));
            assertBytesEqual(chunk, dec.readInbound());
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void senderDirectUnitCheckForBypassAndEviction() {
        var cfg = NetOptCodecConfig.SessionCacheConfig.of(2, 10_000, 4096, 8192);
        SessionCacheSender sender = new SessionCacheSender(cfg);

        ByteBuf small = Unpooled.wrappedBuffer(randomBytes(4095, 1L));
        ByteBuf tooBig = Unpooled.wrappedBuffer(randomBytes(8193, 2L));
        ByteBuf p1 = Unpooled.wrappedBuffer(randomBytes(5000, 3L));
        ByteBuf p2 = Unpooled.wrappedBuffer(randomBytes(5000, 4L));
        ByteBuf p3 = Unpooled.wrappedBuffer(randomBytes(8000, 5L));

        try {
            assertTrue(sender.lookupOrAllocate(small).isPlain());
            assertTrue(sender.lookupOrAllocate(tooBig).isPlain());

            var r1 = sender.lookupOrAllocate(p1);
            assertTrue(r1.isStore());
            assertEquals(0, r1.evictedSlots().length);

            var r2 = sender.lookupOrAllocate(p2);
            assertTrue(r2.isStore());
            assertEquals(0, r2.evictedSlots().length);
            assertEquals(10_000, sender.usedBytes());

            // 8000 B 无法仅靠淘汰单个 5000 B 放入 10000 B 缓存，必须同时淘汰另一个 5000 B 槽位
            var r3 = sender.lookupOrAllocate(p3);
            assertTrue(r3.isStore());
            assertEquals(r1.slotId(), r3.slotId());
            assertArrayEquals(new int[]{r2.slotId()}, r3.evictedSlots());
            assertEquals(8000, sender.usedBytes());
            assertEquals(1, sender.entryCount());

            var hit3 = sender.lookupOrAllocate(p3);
            assertTrue(hit3.isHit());
            assertEquals(r3.slotId(), hit3.slotId());

            sender.clear();
            assertEquals(0, sender.usedBytes());
            assertEquals(0, sender.entryCount());
        } finally {
            small.release();
            tooBig.release();
            p1.release();
            p2.release();
            p3.release();
        }
    }

    private static void sendAndVerify(EmbeddedChannel enc, EmbeddedChannel dec, byte[] payload) {
        enc.writeOneOutbound(Unpooled.wrappedBuffer(payload));
        enc.writeOutbound(NetOptSignal.FLUSH_NOW);
        drainEncoderToDecoder(enc, dec);
        assertBytesEqual(payload, dec.readInbound());
        assertNull(dec.readInbound());
    }

    private static void drainEncoderToDecoder(EmbeddedChannel enc, EmbeddedChannel dec) {
        ByteBuf wire;
        while ((wire = enc.readOutbound()) != null) {
            dec.writeInbound(wire);
        }
    }

    private static void assertHasFlag(ByteBuf wireFrame, byte expectedFlag) {
        ByteBuf dup = wireFrame.duplicate();
        VarIntCodec.read(dup);
        byte flags = dup.readByte();
        assertNotEquals(0, flags & expectedFlag,
                "Expected flag 0x" + String.format("%02X", expectedFlag) + " in flags=0x" + String.format("%02X", flags));
    }

    private static byte[] randomBytes(int len, long seed) {
        byte[] out = new byte[len];
        new Random(seed).nextBytes(out);
        return out;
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

    private static void safeFinish(EmbeddedChannel ch) {
        try {
            ch.finishAndReleaseAll();
        } catch (CorruptedFrameException ignored) {
            // Expected when decoder fails closed with unread bytes
        }
    }
}
