package pwt.netopt.core.cache;

import io.netty.buffer.ByteBuf;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.protocol.NetOptConstants;

/**
 * 确定性 Gear-Hash FastCDC 纯字节分块器（基于 Xia et al., USENIX ATC '16 Normalized Chunking）。
 * <p>
 * 特性：
 * <ul>
 *   <li>固定确定性 256 项 64-bit Gear 查找表（SplitMix64 固定种子），跨 JVM/平台 100% 一致；</li>
 *   <li>直接操作 Netty {@link ByteBuf}，不分配任何临时 {@code byte[]}，不修改 {@code readerIndex}/{@code writerIndex}；</li>
 *   <li>归一化双掩码策略：{@code [minChunk, normalSize)} 使用强掩码 {@code maskS}（抑制碎片块），
 *       {@code [normalSize, maxChunk)} 使用弱掩码 {@code maskL}（快速收敛），将块大小紧密聚合在 {@code avgChunk} 附近。</li>
 * </ul>
 */
public final class FastCdcChunker {
    private static final long GEAR_SEED = 0x5057544E43444331L; // "PWTNCDC1"
    private static final long[] GEAR = buildGearTable();
    private static final int DIRECT_SCAN_CHUNK_BYTES = 4096;
    private static final ThreadLocal<byte[]> DIRECT_SCAN_BUFFER =
            ThreadLocal.withInitial(() -> new byte[DIRECT_SCAN_CHUNK_BYTES]);

    private final int minChunkBytes;
    private final int avgChunkBytes;
    private final int maxChunkBytes;
    private final int normalSize;
    private final long maskS;
    private final long maskL;

    public FastCdcChunker(int minChunkBytes, int avgChunkBytes, int maxChunkBytes) {
        if (minChunkBytes < 64) {
            throw new IllegalArgumentException("minChunkBytes must be >= 64: " + minChunkBytes);
        }
        if (avgChunkBytes < minChunkBytes) {
            throw new IllegalArgumentException("avgChunkBytes must be >= minChunkBytes: " + avgChunkBytes);
        }
        if (maxChunkBytes < avgChunkBytes) {
            throw new IllegalArgumentException("maxChunkBytes must be >= avgChunkBytes: " + maxChunkBytes);
        }
        this.minChunkBytes = minChunkBytes;
        this.avgChunkBytes = avgChunkBytes;
        this.maxChunkBytes = maxChunkBytes;
        this.normalSize = Math.max(minChunkBytes, Math.min(maxChunkBytes, avgChunkBytes));

        int bits = Math.max(1, 31 - Integer.numberOfLeadingZeros(avgChunkBytes));
        int strongBits = Math.min(63, bits + 1);
        int weakBits = Math.max(1, Math.min(63, bits - 1));
        this.maskS = -1L << (64 - strongBits);
        this.maskL = -1L << (64 - weakBits);
    }

    public static FastCdcChunker defaultChunker() {
        return new FastCdcChunker(
                NetOptConstants.DEFAULT_CDC_MIN_CHUNK_BYTES,
                NetOptConstants.DEFAULT_CDC_AVG_CHUNK_BYTES,
                NetOptConstants.DEFAULT_CDC_MAX_CHUNK_BYTES
        );
    }

    public static FastCdcChunker fromConfig(NetOptCodecConfig.LargePacketConfig config) {
        if (config == null || !config.enabled() || !config.cdcEnabled()) {
            throw new IllegalArgumentException("FastCdcChunker requires an enabled LargePacketConfig with cdcEnabled=true");
        }
        return new FastCdcChunker(
                config.cdcMinChunkBytes(),
                config.cdcAvgChunkBytes(),
                config.cdcMaxChunkBytes()
        );
    }

    public int minChunkBytes() {
        return minChunkBytes;
    }

    public int avgChunkBytes() {
        return avgChunkBytes;
    }

    public int maxChunkBytes() {
        return maxChunkBytes;
    }

    /**
     * 计算从 {@code startOffset} 开始的下一个切块结束位置（exclusive），保证返回值位于 {@code (startOffset, endOffset]}。
     * 不会修改 {@code src} 的读写索引与引用计数，零堆分配。
     */
    public int nextCut(ByteBuf src, int startOffset, int endOffset) {
        if (startOffset >= endOffset) {
            return endOffset;
        }
        int remaining = endOffset - startOffset;
        if (remaining <= minChunkBytes) {
            return endOffset;
        }
        int maxPos = startOffset + Math.min(remaining, maxChunkBytes);
        int normalPos = startOffset + Math.min(remaining, normalSize);

        if (src.hasArray()) {
            return nextCutArray(src.array(), src.arrayOffset(), startOffset, normalPos, maxPos);
        }

        byte[] scratch = DIRECT_SCAN_BUFFER.get();
        long fp = 0L;
        int i = startOffset + minChunkBytes;
        while (i < normalPos) {
            int step = Math.min(DIRECT_SCAN_CHUNK_BYTES, normalPos - i);
            src.getBytes(i, scratch, 0, step);
            for (int j = 0; j < step; j++) {
                fp = (fp << 1) + GEAR[scratch[j] & 0xFF];
                if ((fp & maskS) == 0L) {
                    return i + j + 1;
                }
            }
            i += step;
        }
        while (i < maxPos) {
            int step = Math.min(DIRECT_SCAN_CHUNK_BYTES, maxPos - i);
            src.getBytes(i, scratch, 0, step);
            for (int j = 0; j < step; j++) {
                fp = (fp << 1) + GEAR[scratch[j] & 0xFF];
                if ((fp & maskL) == 0L) {
                    return i + j + 1;
                }
            }
            i += step;
        }
        return maxPos;
    }

    private int nextCutArray(byte[] array, int baseOffset, int startOffset, int normalPos, int maxPos) {
        long fp = 0L;
        int i = startOffset + minChunkBytes;
        for (; i < normalPos; i++) {
            fp = (fp << 1) + GEAR[array[baseOffset + i] & 0xFF];
            if ((fp & maskS) == 0L) {
                return i + 1;
            }
        }
        for (; i < maxPos; i++) {
            fp = (fp << 1) + GEAR[array[baseOffset + i] & 0xFF];
            if ((fp & maskL) == 0L) {
                return i + 1;
            }
        }
        return maxPos;
    }

    private static long[] buildGearTable() {
        long[] table = new long[256];
        long state = GEAR_SEED;
        for (int i = 0; i < 256; i++) {
            state += 0x9E3779B97F4A7C15L;
            long z = state;
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            table[i] = z ^ (z >>> 31);
        }
        return table;
    }
}
