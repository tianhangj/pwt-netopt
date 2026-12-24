package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;
import pwt.netopt.core.protocol.VarIntCodec;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 对比验证 {@code windowLog = 16 / 19 / 20} × {@code level = 1 / 3} 在纯区块样本与混合样本上的
 * 压缩后字节数、压缩比与编码耗时，确保大窗口（512 KB / 1 MB）相对原 64 KB 窗口在区块跨帧复用上带来显著收益。
 */
class ZstdWindowLevelComparisonTest {

    private static final int[] WINDOW_LOGS = {16, 19, 20};
    private static final int[] LEVELS = {1, 3};

    private record BenchResult(int windowLog, int level, long rawBytes, long wireBytes, int frames, double medianMs) {
        double ratioPct() {
            return rawBytes == 0 ? 0.0 : (double) wireBytes * 100.0 / rawBytes;
        }
    }

    @Test
    void compareWindowLogAndLevelOnChunksAndMixedStreams() {
        List<byte[]> chunks = generateRealisticChunkPackets(48);
        List<byte[]> mixed = generateRealisticMixedPackets(chunks);

        Map<String, BenchResult> chunkResults = benchmarkSuite("PURE_CHUNKS", chunks, 1);
        Map<String, BenchResult> mixedResults = benchmarkSuite("MIXED_STREAM", mixed, 47);

        BenchResult chunkW16L1 = chunkResults.get("w16_l1");
        BenchResult chunkW19L1 = chunkResults.get("w19_l1");
        BenchResult chunkW20L1 = chunkResults.get("w20_l1");
        BenchResult chunkW16L3 = chunkResults.get("w16_l3");
        BenchResult chunkW19L3 = chunkResults.get("w19_l3");
        BenchResult chunkW20L3 = chunkResults.get("w20_l3");

        // 核心断言 1：纯区块样本上，windowLog=19/20 + level=3（双链表哈希深度足以匹配跨区块大窗口）
        // 必须显著优于 windowLog=16（64 KB 装不下 2 个区块），且 windowLog=20 优于 windowLog=19
        assertTrue(chunkW19L3.wireBytes() < chunkW16L3.wireBytes(),
                "Expected w19/l3 < w16/l3 on pure chunks: " + chunkW19L3.wireBytes() + " vs " + chunkW16L3.wireBytes());
        assertTrue(chunkW20L3.wireBytes() < chunkW19L3.wireBytes(),
                "Expected w20/l3 < w19/l3 on pure chunks: " + chunkW20L3.wireBytes() + " vs " + chunkW19L3.wireBytes());
        assertTrue(chunkW20L3.wireBytes() < chunkW16L1.wireBytes(),
                "Expected w20/l3 < w16/l1 on pure chunks: " + chunkW20L3.wireBytes() + " vs " + chunkW16L1.wireBytes());

        double chunkGainVsOldDefaultPct = (1.0 - (double) chunkW20L3.wireBytes() / chunkW16L1.wireBytes()) * 100.0;
        assertTrue(chunkGainVsOldDefaultPct > 15.0,
                "Expected >15% chunk wire reduction from (w16,l1) to (w20,l3), actual=" + chunkGainVsOldDefaultPct + "%");

        // 核心断言 2：混合样本上，新默认 (w20, l3) 必须明显优于旧默认 (w16, l1) 与小窗口 (w16, l3)
        BenchResult mixedW16L1 = mixedResults.get("w16_l1");
        BenchResult mixedW16L3 = mixedResults.get("w16_l3");
        BenchResult mixedW20L3 = mixedResults.get("w20_l3");
        assertTrue(mixedW20L3.wireBytes() < mixedW16L1.wireBytes(),
                "Expected w20/l3 < w16/l1 on mixed stream: " + mixedW20L3.wireBytes() + " vs " + mixedW16L1.wireBytes());
        assertTrue(mixedW20L3.wireBytes() < mixedW16L3.wireBytes(),
                "Expected w20/l3 < w16/l3 on mixed stream: " + mixedW20L3.wireBytes() + " vs " + mixedW16L3.wireBytes());
    }

    private static Map<String, BenchResult> benchmarkSuite(String name, List<byte[]> packets, int flushEvery) {
        long rawBytes = 0;
        for (byte[] p : packets) {
            rawBytes += p.length;
        }
        long zlib6Wire = measureVanillaZlib6Wire(packets, 256);

        Map<String, BenchResult> results = new LinkedHashMap<>();
        System.out.printf(Locale.ROOT,
                "%n=== Zstd WindowLog x Level Benchmark [%s] (packets=%d, raw=%d B, vanillaZlib6Wire=%d B) ===%n",
                name, packets.size(), rawBytes, zlib6Wire);
        System.out.printf(Locale.ROOT,
                "%-8s %-6s %12s %10s %12s %12s %10s %8s%n",
                "winLog", "level", "wireBytes", "wire/raw", "vs_w16_l1", "vs_zlib6", "medianMs", "frames");

        long baselineW16L1 = -1;
        for (int wl : WINDOW_LOGS) {
            for (int lvl : LEVELS) {
                NetOptCodecConfig cfg = new NetOptCodecConfig(
                        true,
                        true,
                        wl,
                        lvl,
                        NetOptConstants.FAST_COMPRESSION_LEVEL,
                        NetOptConstants.DEFAULT_S2C_COMPRESS_THRESHOLD,
                        NetOptConstants.DEFAULT_C2S_COMPRESS_THRESHOLD,
                        NetOptConstants.DEFAULT_FLUSH_THRESHOLD_BYTES,
                        NetOptConstants.DEFAULT_MAX_BATCH_BYTES,
                        NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS,
                        NetOptConstants.DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES,
                        NetOptConstants.DEFAULT_MAX_FRAME_BYTES,
                        NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES,
                        true
                );

                // 首轮完整校验编解码字节一致性
                RunMetrics verified = runOnce(packets, flushEvery, cfg, true);
                // 预热 1 轮 + 正式测速 3 轮取中位数（兼顾 PARANOID 泄漏检测开销）
                runOnce(packets, flushEvery, cfg, false);
                long[] samplesNs = new long[3];
                for (int r = 0; r < samplesNs.length; r++) {
                    RunMetrics m = runOnce(packets, flushEvery, cfg, false);
                    assertEquals(verified.wireBytes(), m.wireBytes(), "Deterministic wire size changed");
                    samplesNs[r] = m.encodeNanos();
                }
                Arrays.sort(samplesNs);
                double medianMs = samplesNs[samplesNs.length / 2] / 1_000_000.0;

                if (baselineW16L1 < 0) {
                    baselineW16L1 = verified.wireBytes();
                }
                double vsOld = (1.0 - (double) verified.wireBytes() / baselineW16L1) * 100.0;
                double vsZlib = (1.0 - (double) verified.wireBytes() / zlib6Wire) * 100.0;

                BenchResult br = new BenchResult(wl, lvl, rawBytes, verified.wireBytes(), verified.frames(), medianMs);
                results.put("w" + wl + "_l" + lvl, br);

                System.out.printf(Locale.ROOT,
                        "%-8d %-6d %12d %9.2f%% %+11.2f%% %+11.2f%% %9.2fms %8d%n",
                        wl, lvl, br.wireBytes(), br.ratioPct(), vsOld, vsZlib, br.medianMs(), br.frames());
            }
        }
        return results;
    }

    private record RunMetrics(long wireBytes, int frames, long encodeNanos) {}

    private static RunMetrics runOnce(List<byte[]> packets, int flushEvery, NetOptCodecConfig cfg, boolean verifyDecode) {
        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg));
        EmbeddedChannel dec = verifyDecode ? new EmbeddedChannel(new NetOptFrameDecoder(cfg, false)) : null;
        enc.freezeTime();

        long wireBytes = 0;
        int frames = 0;
        int decodedIndex = 0;
        long startNs = System.nanoTime();
        try {
            int n = packets.size();
            for (int i = 0; i < n; i++) {
                byte[] pkt = packets.get(i);
                enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));

                if ((i + 1) % flushEvery == 0 || i == n - 1) {
                    enc.writeOutbound(NetOptSignal.FLUSH_NOW);
                    ByteBuf wire;
                    while ((wire = enc.readOutbound()) != null) {
                        wireBytes += wire.readableBytes();
                        frames++;
                        if (dec == null) {
                            wire.release();
                            continue;
                        }
                        dec.writeInbound(wire);
                        ByteBuf decoded;
                        while ((decoded = dec.readInbound()) != null) {
                            try {
                                byte[] actual = new byte[decoded.readableBytes()];
                                decoded.readBytes(actual);
                                assertArrayEquals(packets.get(decodedIndex), actual,
                                        "Decoded packet mismatch at index " + decodedIndex);
                                decodedIndex++;
                            } finally {
                                decoded.release();
                            }
                        }
                    }
                }
            }
            long elapsedNs = System.nanoTime() - startNs;
            if (dec != null) {
                assertEquals(packets.size(), decodedIndex, "Decoded packet count mismatch");
            }
            return new RunMetrics(wireBytes, frames, elapsedNs);
        } finally {
            enc.finishAndReleaseAll();
            if (dec != null) {
                dec.finishAndReleaseAll();
            }
        }
    }

    /**
     * 构造贴近原版主世界区块特征的 48 个区块包（每个 ~36 KB，单块超过半个 64 KB 窗口）：
     * 含高度图、24 层 paletted 区块段、生物群系、天空/方块光照 nibble 数组，
     * 并在相邻/同生态区块间共享大段地形与洞穴层模板（模拟真实主世界大窗口跨区块匹配特征）。
     */
    private static List<byte[]> generateRealisticChunkPackets(int count) {
        Random rng = new Random(20261224L);

        // 构造 8 种代表不同地形生态的 32 KB 区块基底模板（模拟平原、森林、海洋、山地、深板岩洞穴等）
        byte[][] biomeTemplates = new byte[8][34 * 1024];
        for (int b = 0; b < biomeTemplates.length; b++) {
            byte[] tpl = biomeTemplates[b];
            // 高度图与区块元数据头部 (~2 KB)
            for (int i = 0; i < 2048; i++) {
                tpl[i] = (byte) ((b * 17 + (i / 16) * 5 + rng.nextInt(3)) & 0xFF);
            }
            // 地下基岩/深板岩/石头层 (~16 KB，含矿脉与洞穴高熵噪声)
            for (int i = 2048; i < 18 * 1024; i++) {
                int section = (i - 2048) / 1024;
                int v = rng.nextInt(100);
                if (v < 70) {
                    tpl[i] = (byte) ((section * 13 + b * 7 + (i & 7)) & 0xFF);
                } else {
                    tpl[i] = (byte) rng.nextInt(256);
                }
            }
            // 地表建筑/树木/水体 + 光照 nibble 数组 (~16 KB)
            for (int i = 18 * 1024; i < tpl.length; i++) {
                int v = rng.nextInt(100);
                if (v < 55) {
                    tpl[i] = (byte) ((0xF0 | ((b + i / 32) & 0x0F)));
                } else {
                    tpl[i] = (byte) rng.nextInt(256);
                }
            }
        }

        List<byte[]> chunks = new ArrayList<>(count);
        for (int idx = 0; idx < count; idx++) {
            // 相邻区块在 8 种地形模板之间循环出现（间距 ~280 KB，超出 64 KB 窗口但完全落在 512 KB / 1 MB 窗口内）
            byte[] tpl = biomeTemplates[idx % biomeTemplates.length];
            byte[] pkt = new byte[1 + 8 + tpl.length];
            ByteBuffer bb = ByteBuffer.wrap(pkt);
            bb.put((byte) 0x27); // PLAY:CHUNK_DATA 模拟 ID
            bb.putInt(idx % 8 - 4); // chunkX
            bb.putInt(idx / 8 - 3); // chunkZ
            System.arraycopy(tpl, 0, pkt, 9, tpl.length);

            // 为每个区块注入约 8% 局部地形差异与实体/方块变化
            int mutations = tpl.length / 12;
            for (int m = 0; m < mutations; m++) {
                int pos = 9 + rng.nextInt(tpl.length);
                pkt[pos] = (byte) (pkt[pos] ^ (1 + rng.nextInt(255)));
            }
            chunks.add(pkt);
        }
        return chunks;
    }

    /**
     * 构造与生产基线比例相近的混合下行流：
     * 实体移动/速度小包 + 计分板更新中包 + 均匀穿插的全部 48 个区块包。
     */
    private static List<byte[]> generateRealisticMixedPackets(List<byte[]> chunks) {
        Random rng = new Random(123456L);
        int totalPackets = 4_700;
        List<byte[]> stream = new ArrayList<>(totalPackets);
        int chunkIdx = 0;

        for (int i = 0; i < totalPackets; i++) {
            if ((i + 1) * chunks.size() / totalPackets > chunkIdx) {
                stream.add(chunks.get(chunkIdx++));
                continue;
            }
            double roll = rng.nextDouble();
            if (roll < 0.20) {
                String player = "PWT_" + (1000 + rng.nextInt(40));
                String text = "\u0062" + player + "|survival|" + rng.nextInt(100000) + "|" + player + " survival points";
                stream.add(text.getBytes(StandardCharsets.UTF_8));
            } else if ((i & 1) == 0) {
                // 实体速度小包 (~12 B)
                byte[] p = new byte[12];
                p[0] = 0x5E;
                int entityId = 12000 + (roll < 0.60 ? (i % 47) : rng.nextInt(500));
                p[1] = (byte) (entityId & 0xFF);
                p[2] = (byte) ((entityId >> 8) & 0xFF);
                for (int b = 3; b < p.length; b++) {
                    p[b] = (byte) (roll < 0.60 ? ((entityId + b) & 0x1F) : rng.nextInt(256));
                }
                stream.add(p);
            } else {
                // 实体相对移动小包 (~10 B)
                byte[] p = new byte[10];
                p[0] = 0x2E;
                int entityId = 12000 + (roll < 0.60 ? (i % 47) : rng.nextInt(500));
                p[1] = (byte) (entityId & 0xFF);
                p[2] = (byte) ((entityId >> 8) & 0xFF);
                for (int b = 3; b < p.length; b++) {
                    p[b] = (byte) (roll < 0.60 ? ((entityId * 3 + b) & 0x3F) : rng.nextInt(256));
                }
                stream.add(p);
            }
        }
        return stream;
    }

    /**
     * 近似计算原版/Velocity 单包 zlib(level=6, threshold=256) 线上字节数作为参考基线。
     */
    private static long measureVanillaZlib6Wire(List<byte[]> packets, int threshold) {
        Deflater deflater = new Deflater(6);
        byte[] tmp = new byte[128 * 1024];
        long wire = 0;
        try {
            for (byte[] pkt : packets) {
                if (pkt.length < threshold) {
                    int body = 1 + pkt.length; // dataLength=0 (1B) + raw
                    wire += VarIntCodec.encodedSize(body) + body;
                } else {
                    deflater.reset();
                    deflater.setInput(pkt);
                    deflater.finish();
                    int compressedLen = 0;
                    while (!deflater.finished()) {
                        compressedLen += deflater.deflate(tmp, 0, tmp.length);
                    }
                    int body = VarIntCodec.encodedSize(pkt.length) + compressedLen;
                    wire += VarIntCodec.encodedSize(body) + body;
                }
            }
        } finally {
            deflater.end();
        }
        return wire;
    }
}
