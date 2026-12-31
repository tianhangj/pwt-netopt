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
        SessionCacheConfig sessionCache,
        LargePacketConfig largePacket,
        AdaptiveFlushConfig adaptiveFlush,
        boolean externalFlushDriven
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
        public static final SessionCacheConfig DEFAULT_CDC = new SessionCacheConfig(
                true,
                NetOptConstants.DEFAULT_CDC_CACHE_MAX_SLOTS,
                NetOptConstants.DEFAULT_CACHE_MAX_BYTES,
                NetOptConstants.DEFAULT_CDC_CACHE_MIN_ENTRY_BYTES,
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

        /**
         * 与未支持 {@code params_v2} 的旧版 v2 客户端（{@code cff4468}）协商最终缓存参数：
         * 旧版客户端收到 6 字节 {@code negotiate_v1} 时以 {@link #DEFAULT} 为基线再与自身上限取交集，
         * 服务端必须将最终参数约束在 {@code min(server, DEFAULT, client)} 以内，确保绝不越过客户端槽位与字节上限。
         */
        public SessionCacheConfig intersectLegacyV2Client(int clientMaxSlots, int clientMaxCacheBytes) {
            if (!enabled) {
                return DISABLED;
            }
            SessionCacheConfig clientBase = DEFAULT.intersectClientLimits(clientMaxSlots, clientMaxCacheBytes);
            if (!clientBase.enabled()) {
                return DISABLED;
            }
            int effectiveSlots = Math.min(this.maxSlots, clientBase.maxSlots());
            int effectiveBytes = Math.min(this.maxCacheBytes, clientBase.maxCacheBytes());
            int effectiveMinEntry = Math.max(this.minEntryBytes, DEFAULT.minEntryBytes());
            int effectiveMaxEntry = Math.min(Math.min(this.maxEntryBytes, clientBase.maxEntryBytes()), effectiveBytes);
            if (effectiveSlots < 1 || effectiveBytes < effectiveMinEntry || effectiveMaxEntry < effectiveMinEntry) {
                return DISABLED;
            }
            return new SessionCacheConfig(true, effectiveSlots, effectiveBytes, effectiveMinEntry, effectiveMaxEntry);
        }
    }

    /**
     * S2C 大小包分流与 FastCDC 块级去重不可变配置（v3）。
     */
    public record LargePacketConfig(
            boolean enabled,
            int thresholdBytes,
            int windowLog,
            int compressionLevel,
            boolean cdcEnabled,
            int cdcMinChunkBytes,
            int cdcAvgChunkBytes,
            int cdcMaxChunkBytes
    ) {
        public static final LargePacketConfig DISABLED = new LargePacketConfig(false, 0, 0, 0, false, 0, 0, 0);
        public static final LargePacketConfig DEFAULT = new LargePacketConfig(
                true,
                NetOptConstants.DEFAULT_LARGE_PACKET_THRESHOLD_BYTES,
                NetOptConstants.DEFAULT_LARGE_WINDOW_LOG,
                NetOptConstants.DEFAULT_LARGE_COMPRESSION_LEVEL,
                true,
                NetOptConstants.DEFAULT_CDC_MIN_CHUNK_BYTES,
                NetOptConstants.DEFAULT_CDC_AVG_CHUNK_BYTES,
                NetOptConstants.DEFAULT_CDC_MAX_CHUNK_BYTES
        );

        public LargePacketConfig {
            if (!enabled) {
                thresholdBytes = 0;
                windowLog = 0;
                compressionLevel = 0;
                cdcEnabled = false;
                cdcMinChunkBytes = 0;
                cdcAvgChunkBytes = 0;
                cdcMaxChunkBytes = 0;
            } else {
                if (thresholdBytes < 256 || thresholdBytes > NetOptConstants.DEFAULT_MAX_FRAME_BYTES) {
                    throw new IllegalArgumentException("Invalid largePacket thresholdBytes: " + thresholdBytes);
                }
                if (windowLog < NetOptConstants.MIN_WINDOW_LOG || windowLog > NetOptConstants.MAX_WINDOW_LOG) {
                    throw new IllegalArgumentException("Invalid largePacket windowLog: " + windowLog);
                }
                if (compressionLevel < NetOptConstants.MIN_LARGE_COMPRESSION_LEVEL
                        || compressionLevel > NetOptConstants.MAX_LARGE_COMPRESSION_LEVEL) {
                    throw new IllegalArgumentException("Invalid largePacket compressionLevel: " + compressionLevel);
                }
                if (cdcEnabled) {
                    if (cdcMinChunkBytes < 64) {
                        throw new IllegalArgumentException("Invalid largePacket cdcMinChunkBytes: " + cdcMinChunkBytes);
                    }
                    if (cdcAvgChunkBytes < cdcMinChunkBytes) {
                        throw new IllegalArgumentException("Invalid largePacket cdcAvgChunkBytes: " + cdcAvgChunkBytes);
                    }
                    if (cdcMaxChunkBytes < cdcAvgChunkBytes || cdcMaxChunkBytes > NetOptConstants.DEFAULT_MAX_FRAME_BYTES) {
                        throw new IllegalArgumentException("Invalid largePacket cdcMaxChunkBytes: " + cdcMaxChunkBytes);
                    }
                }
            }
        }

        public LargePacketConfig withWindowLog(int newWindowLog) {
            if (!enabled) {
                return DISABLED;
            }
            return new LargePacketConfig(
                    true,
                    thresholdBytes,
                    newWindowLog,
                    compressionLevel,
                    cdcEnabled,
                    cdcMinChunkBytes,
                    cdcAvgChunkBytes,
                    cdcMaxChunkBytes
            );
        }

        public LargePacketConfig withCdcEnabled(boolean newCdcEnabled) {
            if (!enabled) {
                return DISABLED;
            }
            int minChunk = newCdcEnabled && cdcMinChunkBytes == 0 ? NetOptConstants.DEFAULT_CDC_MIN_CHUNK_BYTES : cdcMinChunkBytes;
            int avgChunk = newCdcEnabled && cdcAvgChunkBytes == 0 ? NetOptConstants.DEFAULT_CDC_AVG_CHUNK_BYTES : cdcAvgChunkBytes;
            int maxChunk = newCdcEnabled && cdcMaxChunkBytes == 0 ? NetOptConstants.DEFAULT_CDC_MAX_CHUNK_BYTES : cdcMaxChunkBytes;
            return new LargePacketConfig(
                    true,
                    thresholdBytes,
                    windowLog,
                    compressionLevel,
                    newCdcEnabled,
                    minChunk,
                    avgChunk,
                    maxChunk
            );
        }
    }

    /**
     * S2C 密度自适应动态微批 Flush 不可变配置。
     */
    public record AdaptiveFlushConfig(
            boolean enabled,
            int minIntervalMs,
            int maxIntervalMs,
            int lowDensityPps,
            int highDensityPps,
            int idleGapMs
    ) {
        public static final AdaptiveFlushConfig DISABLED = new AdaptiveFlushConfig(false, 0, 0, 0, 0, 0);
        public static final AdaptiveFlushConfig DEFAULT = new AdaptiveFlushConfig(
                true,
                NetOptConstants.DEFAULT_MIN_FLUSH_INTERVAL_MS,
                NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS,
                NetOptConstants.DEFAULT_ADAPTIVE_LOW_DENSITY_PPS,
                NetOptConstants.DEFAULT_ADAPTIVE_HIGH_DENSITY_PPS,
                NetOptConstants.DEFAULT_ADAPTIVE_IDLE_GAP_MS
        );

        public AdaptiveFlushConfig {
            if (!enabled) {
                minIntervalMs = 0;
                maxIntervalMs = 0;
                lowDensityPps = 0;
                highDensityPps = 0;
                idleGapMs = 0;
            } else {
                if (minIntervalMs < 1) {
                    throw new IllegalArgumentException("Invalid adaptiveFlush minIntervalMs: " + minIntervalMs);
                }
                if (maxIntervalMs < minIntervalMs) {
                    throw new IllegalArgumentException("Invalid adaptiveFlush maxIntervalMs: " + maxIntervalMs);
                }
                if (lowDensityPps < 0) {
                    throw new IllegalArgumentException("Invalid adaptiveFlush lowDensityPps: " + lowDensityPps);
                }
                if (highDensityPps < lowDensityPps) {
                    throw new IllegalArgumentException("Invalid adaptiveFlush highDensityPps: " + highDensityPps);
                }
                if (idleGapMs < 0) {
                    throw new IllegalArgumentException("Invalid adaptiveFlush idleGapMs: " + idleGapMs);
                }
            }
        }
    }

    public NetOptCodecConfig {
        if (sessionCache == null) {
            sessionCache = SessionCacheConfig.DISABLED;
        }
        if (largePacket == null) {
            largePacket = LargePacketConfig.DISABLED;
        }
        if (adaptiveFlush == null) {
            adaptiveFlush = AdaptiveFlushConfig.DISABLED;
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
                SessionCacheConfig.DISABLED,
                LargePacketConfig.DISABLED,
                AdaptiveFlushConfig.DISABLED,
                false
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
                SessionCacheConfig.DISABLED,
                LargePacketConfig.DISABLED,
                AdaptiveFlushConfig.DISABLED,
                false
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
            boolean flushOnChannelFlush,
            SessionCacheConfig sessionCache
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
                sessionCache,
                LargePacketConfig.DISABLED,
                AdaptiveFlushConfig.DISABLED,
                false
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
                sessionCache,
                largePacket,
                adaptiveFlush,
                externalFlushDriven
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
                sessionCache != null ? sessionCache : SessionCacheConfig.DISABLED,
                largePacket,
                adaptiveFlush,
                externalFlushDriven
        );
    }

    public NetOptCodecConfig withLargePacket(LargePacketConfig largePacket) {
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
                sessionCache,
                largePacket != null ? largePacket : LargePacketConfig.DISABLED,
                adaptiveFlush,
                externalFlushDriven
        );
    }

    public NetOptCodecConfig withAdaptiveFlush(AdaptiveFlushConfig adaptiveFlush) {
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
                sessionCache,
                largePacket,
                adaptiveFlush != null ? adaptiveFlush : AdaptiveFlushConfig.DISABLED,
                externalFlushDriven
        );
    }

    public NetOptCodecConfig withExternalFlushDriven(boolean externalFlushDriven) {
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
                sessionCache,
                largePacket,
                adaptiveFlush,
                externalFlushDriven
        );
    }

    /**
     * 基于当前配置快照与实际协商结果生成最终生效的不可变编解码配置，确保两端 windowLog / maxBatchBytes / caps 严格一致。
     */
    public NetOptCodecConfig withNegotiated(byte negotiatedCaps, int negotiatedWindowLog, int negotiatedMaxBatchBytes) {
        return withNegotiated(
                negotiatedCaps,
                negotiatedWindowLog,
                negotiatedMaxBatchBytes,
                this.sessionCache,
                this.largePacket.enabled() ? this.largePacket.windowLog() : NetOptConstants.DEFAULT_LARGE_WINDOW_LOG
        );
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
        return withNegotiated(
                negotiatedCaps,
                negotiatedWindowLog,
                negotiatedMaxBatchBytes,
                negotiatedSessionCache,
                this.largePacket.enabled() ? this.largePacket.windowLog() : NetOptConstants.DEFAULT_LARGE_WINDOW_LOG
        );
    }

    /**
     * 基于当前配置快照与实际协商结果（含 v3 大小包分流与独立大包窗口参数）生成最终生效的不可变编解码配置。
     */
    public NetOptCodecConfig withNegotiated(
            byte negotiatedCaps,
            int negotiatedWindowLog,
            int negotiatedMaxBatchBytes,
            SessionCacheConfig negotiatedSessionCache,
            int negotiatedLargeWindowLog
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
        boolean largeCap = (negotiatedCaps & NetOptConstants.CAP_LARGE_SPLIT) != 0;
        boolean cdcCap = (negotiatedCaps & NetOptConstants.CAP_CDC_CACHE) != 0;
        LargePacketConfig effectiveLarge;
        if (largeCap && this.largePacket.enabled()) {
            int safeLargeWl = Math.max(
                    NetOptConstants.MIN_WINDOW_LOG,
                    Math.min(NetOptConstants.MAX_WINDOW_LOG, negotiatedLargeWindowLog)
            );
            boolean effectiveCdc = cdcCap && this.largePacket.cdcEnabled() && effectiveCache.enabled();
            effectiveLarge = new LargePacketConfig(
                    true,
                    this.largePacket.thresholdBytes(),
                    safeLargeWl,
                    this.largePacket.compressionLevel(),
                    effectiveCdc,
                    this.largePacket.cdcMinChunkBytes(),
                    this.largePacket.cdcAvgChunkBytes(),
                    this.largePacket.cdcMaxChunkBytes()
            );
        } else {
            effectiveLarge = LargePacketConfig.DISABLED;
        }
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
                effectiveCache,
                effectiveLarge,
                adaptiveFlush,
                externalFlushDriven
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
                sessionCache != null ? sessionCache : SessionCacheConfig.DISABLED,
                LargePacketConfig.DISABLED,
                AdaptiveFlushConfig.DISABLED,
                false
        );
    }

    public static NetOptCodecConfig fromNegotiatedCaps(byte caps, int windowLog, int maxBatchBytes) {
        SessionCacheConfig cacheCfg = (caps & NetOptConstants.CAP_SESSION_CACHE) != 0
                ? SessionCacheConfig.DEFAULT
                : SessionCacheConfig.DISABLED;
        return fromNegotiatedCaps(caps, windowLog, maxBatchBytes, cacheCfg, NetOptConstants.DEFAULT_LARGE_WINDOW_LOG);
    }

    public static NetOptCodecConfig fromNegotiatedCaps(
            byte caps,
            int windowLog,
            int maxBatchBytes,
            SessionCacheConfig sessionCache
    ) {
        return fromNegotiatedCaps(caps, windowLog, maxBatchBytes, sessionCache, NetOptConstants.DEFAULT_LARGE_WINDOW_LOG);
    }

    public static NetOptCodecConfig fromNegotiatedCaps(
            byte caps,
            int windowLog,
            int maxBatchBytes,
            SessionCacheConfig sessionCache,
            int largeWindowLog
    ) {
        boolean zstd = (caps & NetOptConstants.CAP_ZSTD_STREAM) != 0 && ZstdNativeAvailability.isAvailable();
        boolean batch = (caps & NetOptConstants.CAP_BATCH_FRAME) != 0;
        boolean cacheCap = (caps & NetOptConstants.CAP_SESSION_CACHE) != 0;
        SessionCacheConfig effectiveCache = (cacheCap && sessionCache != null && sessionCache.enabled())
                ? sessionCache
                : SessionCacheConfig.DISABLED;
        boolean largeCap = (caps & NetOptConstants.CAP_LARGE_SPLIT) != 0;
        boolean cdcCap = (caps & NetOptConstants.CAP_CDC_CACHE) != 0;
        LargePacketConfig effectiveLarge;
        if (largeCap) {
            int safeLargeWl = Math.max(
                    NetOptConstants.MIN_WINDOW_LOG,
                    Math.min(NetOptConstants.MAX_WINDOW_LOG, largeWindowLog)
            );
            effectiveLarge = new LargePacketConfig(
                    true,
                    NetOptConstants.DEFAULT_LARGE_PACKET_THRESHOLD_BYTES,
                    safeLargeWl,
                    NetOptConstants.DEFAULT_LARGE_COMPRESSION_LEVEL,
                    cdcCap && effectiveCache.enabled(),
                    NetOptConstants.DEFAULT_CDC_MIN_CHUNK_BYTES,
                    NetOptConstants.DEFAULT_CDC_AVG_CHUNK_BYTES,
                    NetOptConstants.DEFAULT_CDC_MAX_CHUNK_BYTES
            );
        } else {
            effectiveLarge = LargePacketConfig.DISABLED;
        }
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
                effectiveCache,
                effectiveLarge,
                AdaptiveFlushConfig.DISABLED,
                false
        );
    }
}
