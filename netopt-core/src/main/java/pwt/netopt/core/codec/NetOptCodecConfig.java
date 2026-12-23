package pwt.netopt.core.codec;

import pwt.netopt.core.protocol.NetOptConstants;

/**
 * 传输层编解码器不可变配置。
 */
public record NetOptCodecConfig(
        boolean zstdEnabled,
        boolean batchEnabled,
        int windowLog,
        int compressionLevel,
        int fastCompressionLevel,
        int s2cCompressThreshold,
        int c2sCompressThreshold,
        int flushThresholdBytes,
        int maxBatchBytes,
        int flushIntervalMs,
        int adaptiveFastWatermarkBytes,
        int maxFrameBytes,
        int maxDecompressedBytes,
        boolean flushOnChannelFlush
) {
    public NetOptCodecConfig(
            boolean zstdEnabled,
            boolean batchEnabled,
            int windowLog,
            int compressionLevel,
            int fastCompressionLevel,
            int s2cCompressThreshold,
            int c2sCompressThreshold,
            int flushThresholdBytes,
            int maxBatchBytes,
            int flushIntervalMs,
            int adaptiveFastWatermarkBytes,
            int maxFrameBytes,
            int maxDecompressedBytes
    ) {
        this(
                zstdEnabled,
                batchEnabled,
                windowLog,
                compressionLevel,
                fastCompressionLevel,
                s2cCompressThreshold,
                c2sCompressThreshold,
                flushThresholdBytes,
                maxBatchBytes,
                flushIntervalMs,
                adaptiveFastWatermarkBytes,
                maxFrameBytes,
                maxDecompressedBytes,
                true
        );
    }

    public NetOptCodecConfig withFlushOnChannelFlush(boolean flushOnChannelFlush) {
        return new NetOptCodecConfig(
                zstdEnabled,
                batchEnabled,
                windowLog,
                compressionLevel,
                fastCompressionLevel,
                s2cCompressThreshold,
                c2sCompressThreshold,
                flushThresholdBytes,
                maxBatchBytes,
                flushIntervalMs,
                adaptiveFastWatermarkBytes,
                maxFrameBytes,
                maxDecompressedBytes,
                flushOnChannelFlush
        );
    }

    public static NetOptCodecConfig defaultS2c(boolean zstdEnabled, boolean batchEnabled) {
        return new NetOptCodecConfig(
                zstdEnabled && ZstdNativeAvailability.isAvailable(),
                batchEnabled,
                NetOptConstants.DEFAULT_WINDOW_LOG,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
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
    }

    public static NetOptCodecConfig fromNegotiatedCaps(byte caps, int windowLog, int maxBatchBytes) {
        boolean zstd = (caps & NetOptConstants.CAP_ZSTD_STREAM) != 0 && ZstdNativeAvailability.isAvailable();
        boolean batch = (caps & NetOptConstants.CAP_BATCH_FRAME) != 0;
        int safeWindowLog = Math.max(10, Math.min(24, windowLog));
        int safeMaxBatch = Math.max(1024, Math.min(NetOptConstants.DEFAULT_MAX_FRAME_BYTES, maxBatchBytes));
        int flushThreshold = Math.min(NetOptConstants.DEFAULT_FLUSH_THRESHOLD_BYTES, safeMaxBatch);
        return new NetOptCodecConfig(
                zstd,
                batch,
                safeWindowLog,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
                NetOptConstants.FAST_COMPRESSION_LEVEL,
                NetOptConstants.DEFAULT_S2C_COMPRESS_THRESHOLD,
                NetOptConstants.DEFAULT_C2S_COMPRESS_THRESHOLD,
                flushThreshold,
                safeMaxBatch,
                NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS,
                NetOptConstants.DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES,
                NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES,
                true
        );
    }
}
