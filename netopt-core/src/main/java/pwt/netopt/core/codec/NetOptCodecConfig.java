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
        boolean flushOnChannelFlush,
        SessionCacheConfig sessionCache
) {
    /**
     * S2C 会话内大包缓存不可变配置。
     */
    public record SessionCacheConfig(
            boolean enabled,
            int maxSlots,
            int maxCacheBytes,
            int minEntryBytes,
            int maxEntryBytes
    ) {
        public static final SessionCacheConfig DISABLED = new SessionCacheConfig(false, 0, 0, 0, 0);
        public static final SessionCacheConfig DEFAULT = new SessionCacheConfig(
                true,
                NetOptConstants.DEFAULT_CACHE_MAX_SLOTS,
                NetOptConstants.DEFAULT_CACHE_MAX_BYTES,
                NetOptConstants.DEFAULT_CACHE_MIN_ENTRY_BYTES,
                NetOptConstants.DEFAULT_CACHE_MAX_ENTRY_BYTES
        );

        public SessionCacheConfig {
            if (!enabled) {
                maxSlots = 0;
                maxCacheBytes = 0;
                minEntryBytes = 0;
                maxEntryBytes = 0;
            } else {
                if (maxSlots < 1 || maxSlots > NetOptConstants.MAX_CACHE_SLOTS) {
                    throw new IllegalArgumentException("Invalid sessionCache maxSlots: " + maxSlots);
                }
                if (maxCacheBytes < 1 || maxCacheBytes > NetOptConstants.MAX_CACHE_BYTES) {
                    throw new IllegalArgumentException("Invalid sessionCache maxCacheBytes: " + maxCacheBytes);
                }
                if (minEntryBytes < 1) {
                    throw new IllegalArgumentException("Invalid sessionCache minEntryBytes: " + minEntryBytes);
                }
                if (maxEntryBytes < minEntryBytes || maxEntryBytes > NetOptConstants.DEFAULT_MAX_FRAME_BYTES) {
                    throw new IllegalArgumentException("Invalid sessionCache maxEntryBytes: " + maxEntryBytes);
                }
            }
        }

        public static SessionCacheConfig of(int maxSlots, int maxCacheBytes, int minEntryBytes, int maxEntryBytes) {
            return new SessionCacheConfig(true, maxSlots, maxCacheBytes, minEntryBytes, maxEntryBytes);
        }

        /**
         * 与客户端上报上限取交集（{@code min(server, client)}）；客户端缺省（{@code <= 0}）时沿用服务端下发值。
         * 双端调用同一函数确保最终生效的 {@code maxSlots / maxCacheBytes / maxEntryBytes} 严格一致。
         */
        public SessionCacheConfig intersectClientLimits(int clientMaxSlots, int clientMaxCacheBytes) {
            if (!enabled) {
                return DISABLED;
            }
            int effectiveSlots = clientMaxSlots > 0 ? Math.min(this.maxSlots, clientMaxSlots) : this.maxSlots;
            int effectiveBytes = clientMaxCacheBytes > 0 ? Math.min(this.maxCacheBytes, clientMaxCacheBytes) : this.maxCacheBytes;
            if (effectiveSlots < 1 || effectiveBytes < this.minEntryBytes) {
                return DISABLED;
            }
            int effectiveMaxEntry = Math.min(this.maxEntryBytes, effectiveBytes);
            if (effectiveMaxEntry < this.minEntryBytes) {
                return DISABLED;
            }
            return new SessionCacheConfig(true, effectiveSlots, effectiveBytes, this.minEntryBytes, effectiveMaxEntry);
        }
    }

    public NetOptCodecConfig {
        if (sessionCache == null) {
            sessionCache = SessionCacheConfig.DISABLED;
        }
    }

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
                false,
                SessionCacheConfig.DISABLED
        );
    }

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
            int maxDecompressedBytes,
            boolean flushOnChannelFlush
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
                flushOnChannelFlush,
                SessionCacheConfig.DISABLED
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
                flushOnChannelFlush,
                sessionCache
        );
    }

    public NetOptCodecConfig withSessionCache(SessionCacheConfig sessionCache) {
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
                flushOnChannelFlush,
                sessionCache != null ? sessionCache : SessionCacheConfig.DISABLED
        );
    }

    /**
     * 基于当前配置快照与实际协商结果生成最终生效的不可变编解码配置，确保两端 windowLog / maxBatchBytes / caps 严格一致。
     */
    public NetOptCodecConfig withNegotiated(byte negotiatedCaps, int negotiatedWindowLog, int negotiatedMaxBatchBytes) {
        return withNegotiated(negotiatedCaps, negotiatedWindowLog, negotiatedMaxBatchBytes, this.sessionCache);
    }

    /**
     * 基于当前配置快照与实际协商结果（含 S2C 会话缓存参数）生成最终生效的不可变编解码配置。
     */
    public NetOptCodecConfig withNegotiated(
            byte negotiatedCaps,
            int negotiatedWindowLog,
            int negotiatedMaxBatchBytes,
            SessionCacheConfig negotiatedSessionCache
    ) {
        boolean zstd = (negotiatedCaps & NetOptConstants.CAP_ZSTD_STREAM) != 0
                && this.zstdEnabled
                && ZstdNativeAvailability.isAvailable();
        boolean batch = (negotiatedCaps & NetOptConstants.CAP_BATCH_FRAME) != 0 && this.batchEnabled;
        boolean cacheCap = (negotiatedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0;
        SessionCacheConfig effectiveCache = (cacheCap
                && this.sessionCache.enabled()
                && negotiatedSessionCache != null
                && negotiatedSessionCache.enabled())
                ? negotiatedSessionCache
                : SessionCacheConfig.DISABLED;
        int safeWindowLog = Math.max(
                NetOptConstants.MIN_WINDOW_LOG,
                Math.min(NetOptConstants.MAX_WINDOW_LOG, negotiatedWindowLog)
        );
        int safeMaxBatch = Math.max(1024, Math.min(this.maxFrameBytes, negotiatedMaxBatchBytes));
        int safeFlushThreshold = Math.min(this.flushThresholdBytes, safeMaxBatch);
        return new NetOptCodecConfig(
                zstd,
                batch,
                safeWindowLog,
                compressionLevel,
                compressionLevel,
                s2cCompressThreshold,
                c2sCompressThreshold,
                safeFlushThreshold,
                safeMaxBatch,
                flushIntervalMs,
                adaptiveFastWatermarkBytes,
                maxFrameBytes,
                maxDecompressedBytes,
                flushOnChannelFlush,
                effectiveCache
        );
    }

    public static NetOptCodecConfig defaultS2c(boolean zstdEnabled, boolean batchEnabled) {
        return defaultS2c(zstdEnabled, batchEnabled, SessionCacheConfig.DISABLED);
    }

    public static NetOptCodecConfig defaultS2c(
            boolean zstdEnabled,
            boolean batchEnabled,
            SessionCacheConfig sessionCache
    ) {
        return new NetOptCodecConfig(
                zstdEnabled && ZstdNativeAvailability.isAvailable(),
                batchEnabled,
                NetOptConstants.DEFAULT_WINDOW_LOG,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
                NetOptConstants.DEFAULT_S2C_COMPRESS_THRESHOLD,
                NetOptConstants.DEFAULT_C2S_COMPRESS_THRESHOLD,
                NetOptConstants.DEFAULT_FLUSH_THRESHOLD_BYTES,
                NetOptConstants.DEFAULT_MAX_BATCH_BYTES,
                NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS,
                NetOptConstants.DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES,
                NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES,
                false,
                sessionCache != null ? sessionCache : SessionCacheConfig.DISABLED
        );
    }

    public static NetOptCodecConfig fromNegotiatedCaps(byte caps, int windowLog, int maxBatchBytes) {
        SessionCacheConfig cacheCfg = (caps & NetOptConstants.CAP_SESSION_CACHE) != 0
                ? SessionCacheConfig.DEFAULT
                : SessionCacheConfig.DISABLED;
        return fromNegotiatedCaps(caps, windowLog, maxBatchBytes, cacheCfg);
    }

    public static NetOptCodecConfig fromNegotiatedCaps(
            byte caps,
            int windowLog,
            int maxBatchBytes,
            SessionCacheConfig sessionCache
    ) {
        boolean zstd = (caps & NetOptConstants.CAP_ZSTD_STREAM) != 0 && ZstdNativeAvailability.isAvailable();
        boolean batch = (caps & NetOptConstants.CAP_BATCH_FRAME) != 0;
        boolean cacheCap = (caps & NetOptConstants.CAP_SESSION_CACHE) != 0;
        SessionCacheConfig effectiveCache = (cacheCap && sessionCache != null && sessionCache.enabled())
                ? sessionCache
                : SessionCacheConfig.DISABLED;
        int safeWindowLog = Math.max(
                NetOptConstants.MIN_WINDOW_LOG,
                Math.min(NetOptConstants.MAX_WINDOW_LOG, windowLog)
        );
        int safeMaxBatch = Math.max(1024, Math.min(NetOptConstants.DEFAULT_MAX_FRAME_BYTES, maxBatchBytes));
        int flushThreshold = Math.min(NetOptConstants.DEFAULT_FLUSH_THRESHOLD_BYTES, safeMaxBatch);
        return new NetOptCodecConfig(
                zstd,
                batch,
                safeWindowLog,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
                NetOptConstants.DEFAULT_S2C_COMPRESS_THRESHOLD,
                NetOptConstants.DEFAULT_C2S_COMPRESS_THRESHOLD,
                flushThreshold,
                safeMaxBatch,
                NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS,
                NetOptConstants.DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES,
                NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES,
                false,
                effectiveCache
        );
    }
}
