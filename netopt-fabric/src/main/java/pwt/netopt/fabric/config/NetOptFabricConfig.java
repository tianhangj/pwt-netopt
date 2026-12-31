package pwt.netopt.fabric.config;

import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.config.SimpleToml;
import pwt.netopt.core.protocol.NetOptConstants;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

/**
 * {@code config/pwt-netopt.toml} 无反射配置读取。
 */
public final class NetOptFabricConfig {
    public enum ServerMode {
        BEHIND_VELOCITY,
        STANDALONE
    }

    public enum SendMode {
        FLUSH_CONSOLIDATION,
        ASYNC_QUEUE,
        VANILLA
    }

    public static final int DEFAULT_FLUSH_CONSOLIDATION_THRESHOLD = 256;
    public static final int DEFAULT_BROADCAST_CACHE_MAX_ENTRIES = 2048;
    public static final int DEFAULT_BROADCAST_CACHE_MAX_BYTES = 16 * 1024 * 1024; // 16 MB

    private static final String DEFAULT_TOML = """
            # pwt-netopt Fabric 双端配置
            debug-pipeline = false

            [server]
            # BEHIND_VELOCITY（默认）：默认关闭后端内网压缩协商（两端统一免压，等效 -1）
            # STANDALONE：无 Velocity 直连模式，启用 netopt-core 协商、微批合帧与流式 Zstd
            mode = "BEHIND_VELOCITY"
            disable-backend-compression = true
            # 发送模式: FLUSH_CONSOLIDATION（默认，每 Tick 合并 Flush，零乱序风险）| ASYNC_QUEUE（MPSC 异步队列对照）| VANILLA（原版直通）
            send-mode = "FLUSH_CONSOLIDATION"
            flush-consolidation-threshold = 256
            # 广播包单 Tick 一次序列化缓存（零拷贝复用 Pooled Direct ByteBuf，Tick 末全量释放；默认关闭，按需开启）
            broadcast-cache-enabled = false
            broadcast-cache-max-entries = 2048
            broadcast-cache-max-bytes = 16777216
            # 以下队列参数仅在 send-mode = "ASYNC_QUEUE" 时生效
            queue-soft-limit = 16384
            queue-hard-limit = 65536
            queue-flush-threshold = 256
            queue-max-pending-bytes = 4194304
            # 已验证不可变的第三方 CustomPayload 通道白名单（允许进入 A 类异步序列化）
            immutable-custom-payloads = []
            # STANDALONE 模式下是否强制要求客户端安装模组
            standalone-required = false
            standalone-handshake-timeout-ms = 3000
            # 当任意一端缺少 Zstd 时是否仍允许退化为 batch-only（默认 false：保留原版 zlib 压缩防止带宽膨胀）
            allow-batch-only-fallback = false

            [compression]
            enabled = true
            window-log = 20
            level = 3
            s2c-compress-threshold = 48
            c2s-compress-threshold = 256
            flush-threshold-bytes = 16384
            max-batch-bytes = 65536
            flush-interval-ms = 8
            adaptive-flush = true
            adaptive-flush-min-ms = 1
            adaptive-flush-max-ms = 8
            adaptive-flush-low-pps = 60
            adaptive-flush-high-pps = 400
            adaptive-flush-idle-gap-ms = 120

            [large-packet]
            # S2C 大小包分流与 FastCDC 块级去重（v3）
            enabled = true
            threshold-bytes = 8192
            window-log = 20
            level = 6
            cdc-enabled = true
            cdc-min-chunk-bytes = 512
            cdc-avg-chunk-bytes = 2048
            cdc-max-chunk-bytes = 8192

            [cache]
            # 客户端（及 STANDALONE 服务端）S2C 会话内大包/块级缓存上限
            enabled = true
            max-slots = 16384
            max-cache-mb = 32
            min-entry-bytes = 256
            max-entry-bytes = 524288
            """;

    private volatile boolean debugPipeline;
    private volatile ServerMode serverMode = ServerMode.BEHIND_VELOCITY;
    private volatile boolean disableBackendCompression = true;
    private volatile SendMode sendMode = SendMode.FLUSH_CONSOLIDATION;
    private volatile int flushConsolidationThreshold = DEFAULT_FLUSH_CONSOLIDATION_THRESHOLD;
    private volatile boolean broadcastCacheEnabled = false;
    private volatile int broadcastCacheMaxEntries = DEFAULT_BROADCAST_CACHE_MAX_ENTRIES;
    private volatile int broadcastCacheMaxBytes = DEFAULT_BROADCAST_CACHE_MAX_BYTES;
    private volatile int queueSoftLimit = 16384;
    private volatile int queueHardLimit = 65536;
    private volatile int queueFlushThreshold = 256;
    private volatile int queueMaxPendingBytes = 4 * 1024 * 1024;
    private volatile Set<String> immutableCustomPayloads = Set.of();
    private volatile boolean standaloneRequired = false;
    private volatile int standaloneHandshakeTimeoutMs = 3000;
    private volatile boolean allowBatchOnlyFallback = false;
    private volatile boolean largeSplitEnabled = true;
    private volatile boolean cdcCacheEnabled = true;
    private volatile boolean cacheEnabled = true;
    private volatile int cacheMaxSlots = NetOptConstants.DEFAULT_CDC_CACHE_MAX_SLOTS;
    private volatile int cacheMaxBytes = NetOptConstants.DEFAULT_CACHE_MAX_BYTES;
    private volatile NetOptCodecConfig codecConfig = NetOptCodecConfig.defaultS2c(
                    true, true, NetOptCodecConfig.SessionCacheConfig.DEFAULT_CDC)
            .withLargePacket(NetOptCodecConfig.LargePacketConfig.DEFAULT)
            .withAdaptiveFlush(NetOptCodecConfig.AdaptiveFlushConfig.DEFAULT);

    private final Path configPath;

    public NetOptFabricConfig(Path configDir) {
        this.configPath = configDir.resolve("pwt-netopt.toml");
    }

    public synchronized void load() throws IOException {
        SimpleToml toml = SimpleToml.loadOrCreate(configPath, DEFAULT_TOML);
        this.debugPipeline = toml.getBoolean("debug-pipeline", false);

        String modeRaw = toml.getString("server.mode", "BEHIND_VELOCITY").toUpperCase(Locale.ROOT);
        this.serverMode = "STANDALONE".equals(modeRaw) ? ServerMode.STANDALONE : ServerMode.BEHIND_VELOCITY;
        this.disableBackendCompression = toml.getBoolean("server.disable-backend-compression", true);

        String sendModeRaw = toml.getString("server.send-mode", "FLUSH_CONSOLIDATION").trim().toUpperCase(Locale.ROOT);
        this.sendMode = switch (sendModeRaw) {
            case "ASYNC_QUEUE" -> SendMode.ASYNC_QUEUE;
            case "VANILLA" -> SendMode.VANILLA;
            default -> SendMode.FLUSH_CONSOLIDATION;
        };
        this.flushConsolidationThreshold = clamp(
                toml.getInt("server.flush-consolidation-threshold", DEFAULT_FLUSH_CONSOLIDATION_THRESHOLD),
                1,
                4096
        );
        this.broadcastCacheEnabled = toml.getBoolean("server.broadcast-cache-enabled", false);
        this.broadcastCacheMaxEntries = clamp(
                toml.getInt("server.broadcast-cache-max-entries", DEFAULT_BROADCAST_CACHE_MAX_ENTRIES),
                16,
                65536
        );
        this.broadcastCacheMaxBytes = clamp(
                toml.getInt("server.broadcast-cache-max-bytes", DEFAULT_BROADCAST_CACHE_MAX_BYTES),
                64 * 1024,
                256 * 1024 * 1024
        );

        this.queueSoftLimit = Math.max(1024, toml.getInt("server.queue-soft-limit", 16384));
        this.queueHardLimit = Math.max(this.queueSoftLimit + 1024, toml.getInt("server.queue-hard-limit", 65536));
        this.queueFlushThreshold = Math.max(16, Math.min(4096, toml.getInt("server.queue-flush-threshold", 256)));
        this.queueMaxPendingBytes = Math.max(256 * 1024, toml.getInt("server.queue-max-pending-bytes", 4 * 1024 * 1024));

        Set<String> whitelist = new LinkedHashSet<>();
        for (String ch : toml.getStringList("server.immutable-custom-payloads")) {
            if (!ch.isBlank()) {
                whitelist.add(ch.trim().toLowerCase(Locale.ROOT));
            }
        }
        this.immutableCustomPayloads = Set.copyOf(whitelist);
        this.standaloneRequired = toml.getBoolean("server.standalone-required", false);
        this.standaloneHandshakeTimeoutMs = Math.max(500, Math.min(15000,
                toml.getInt("server.standalone-handshake-timeout-ms", 3000)));
        this.allowBatchOnlyFallback = toml.getBoolean("server.allow-batch-only-fallback", false);

        boolean zstdEnabled = toml.getBoolean("compression.enabled", true) && ZstdNativeAvailability.isAvailable();
        int windowLog = clamp(
                toml.getInt("compression.window-log", NetOptConstants.DEFAULT_WINDOW_LOG),
                NetOptConstants.MIN_WINDOW_LOG,
                NetOptConstants.MAX_WINDOW_LOG
        );
        int level = clamp(toml.getInt("compression.level", NetOptConstants.DEFAULT_COMPRESSION_LEVEL), -5, 12);
        int s2cThreshold = clamp(toml.getInt("compression.s2c-compress-threshold", NetOptConstants.DEFAULT_S2C_COMPRESS_THRESHOLD), 0, 65536);
        int c2sThreshold = clamp(toml.getInt("compression.c2s-compress-threshold", NetOptConstants.DEFAULT_C2S_COMPRESS_THRESHOLD), 0, 65536);
        int maxBatchBytes = clamp(toml.getInt("compression.max-batch-bytes", NetOptConstants.DEFAULT_MAX_BATCH_BYTES), 1024, 1024 * 1024);
        int flushThreshold = clamp(toml.getInt("compression.flush-threshold-bytes", NetOptConstants.DEFAULT_FLUSH_THRESHOLD_BYTES), 1024, maxBatchBytes);
        int flushIntervalMs = clamp(toml.getInt("compression.flush-interval-ms", NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS), 0, 100);
        boolean adaptiveFlushEnabled = toml.getBoolean("compression.adaptive-flush", true);
        int adaptiveMinMs = clamp(
                toml.getInt("compression.adaptive-flush-min-ms", NetOptConstants.DEFAULT_MIN_FLUSH_INTERVAL_MS),
                1,
                100
        );
        int adaptiveMaxMs = clamp(
                toml.getInt("compression.adaptive-flush-max-ms", NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS),
                adaptiveMinMs,
                100
        );
        int adaptiveLowPps = clamp(
                toml.getInt("compression.adaptive-flush-low-pps", NetOptConstants.DEFAULT_ADAPTIVE_LOW_DENSITY_PPS),
                0,
                100_000
        );
        int adaptiveHighPps = clamp(
                toml.getInt("compression.adaptive-flush-high-pps", NetOptConstants.DEFAULT_ADAPTIVE_HIGH_DENSITY_PPS),
                adaptiveLowPps,
                100_000
        );
        int adaptiveIdleGapMs = clamp(
                toml.getInt("compression.adaptive-flush-idle-gap-ms", NetOptConstants.DEFAULT_ADAPTIVE_IDLE_GAP_MS),
                0,
                1000
        );
        if (!adaptiveFlushEnabled && flushIntervalMs <= 0) {
            flushIntervalMs = 1;
        }
        NetOptCodecConfig.AdaptiveFlushConfig adaptiveFlush = adaptiveFlushEnabled
                ? new NetOptCodecConfig.AdaptiveFlushConfig(
                        true, adaptiveMinMs, adaptiveMaxMs, adaptiveLowPps, adaptiveHighPps, adaptiveIdleGapMs)
                : NetOptCodecConfig.AdaptiveFlushConfig.DISABLED;

        boolean largeEnabled = toml.getBoolean("large-packet.enabled", true);
        int largeThresholdBytes = clamp(
                toml.getInt("large-packet.threshold-bytes", NetOptConstants.DEFAULT_LARGE_PACKET_THRESHOLD_BYTES),
                256,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES
        );
        int largeWindowLog = clamp(
                toml.getInt("large-packet.window-log", NetOptConstants.DEFAULT_LARGE_WINDOW_LOG),
                NetOptConstants.MIN_WINDOW_LOG,
                NetOptConstants.MAX_WINDOW_LOG
        );
        int largeLevel = clamp(
                toml.getInt("large-packet.level", NetOptConstants.DEFAULT_LARGE_COMPRESSION_LEVEL),
                NetOptConstants.MIN_LARGE_COMPRESSION_LEVEL,
                NetOptConstants.MAX_LARGE_COMPRESSION_LEVEL
        );
        boolean cdcEnabled = toml.getBoolean("large-packet.cdc-enabled", true);
        int cdcMinChunk = clamp(
                toml.getInt("large-packet.cdc-min-chunk-bytes", NetOptConstants.DEFAULT_CDC_MIN_CHUNK_BYTES),
                64,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES
        );
        int cdcAvgChunk = clamp(
                toml.getInt("large-packet.cdc-avg-chunk-bytes", NetOptConstants.DEFAULT_CDC_AVG_CHUNK_BYTES),
                cdcMinChunk,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES
        );
        int cdcMaxChunk = clamp(
                toml.getInt("large-packet.cdc-max-chunk-bytes", NetOptConstants.DEFAULT_CDC_MAX_CHUNK_BYTES),
                cdcAvgChunk,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES
        );
        this.largeSplitEnabled = largeEnabled;
        this.cdcCacheEnabled = largeEnabled && cdcEnabled;
        NetOptCodecConfig.LargePacketConfig largePacket = largeEnabled
                ? new NetOptCodecConfig.LargePacketConfig(
                        true,
                        largeThresholdBytes,
                        largeWindowLog,
                        largeLevel,
                        cdcEnabled,
                        cdcMinChunk,
                        cdcAvgChunk,
                        cdcMaxChunk
                )
                : NetOptCodecConfig.LargePacketConfig.DISABLED;

        this.cacheEnabled = toml.getBoolean("cache.enabled", true);
        this.cacheMaxSlots = clamp(
                toml.getInt("cache.max-slots", NetOptConstants.DEFAULT_CDC_CACHE_MAX_SLOTS),
                1,
                NetOptConstants.MAX_CACHE_SLOTS
        );
        int cacheMaxMb = clamp(toml.getInt("cache.max-cache-mb", NetOptConstants.DEFAULT_CACHE_MAX_BYTES / (1024 * 1024)), 1, 256);
        this.cacheMaxBytes = cacheMaxMb * 1024 * 1024;
        int cacheMinEntry = clamp(
                toml.getInt("cache.min-entry-bytes", NetOptConstants.DEFAULT_CDC_CACHE_MIN_ENTRY_BYTES),
                64,
                Math.min(this.cacheMaxBytes, NetOptConstants.DEFAULT_MAX_FRAME_BYTES)
        );
        int cacheMaxEntry = clamp(
                toml.getInt("cache.max-entry-bytes", NetOptConstants.DEFAULT_CACHE_MAX_ENTRY_BYTES),
                cacheMinEntry,
                Math.min(this.cacheMaxBytes, NetOptConstants.DEFAULT_MAX_FRAME_BYTES)
        );
        NetOptCodecConfig.SessionCacheConfig sessionCache = this.cacheEnabled
                ? NetOptCodecConfig.SessionCacheConfig.of(this.cacheMaxSlots, this.cacheMaxBytes, cacheMinEntry, cacheMaxEntry)
                : NetOptCodecConfig.SessionCacheConfig.DISABLED;

        this.codecConfig = new NetOptCodecConfig(
                zstdEnabled,
                true,
                windowLog,
                level,
                level,
                s2cThreshold,
                c2sThreshold,
                flushThreshold,
                maxBatchBytes,
                flushIntervalMs,
                NetOptConstants.DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES,
                NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES,
                false,
                sessionCache,
                largePacket,
                adaptiveFlush,
                false
        );
    }

    public boolean debugPipeline() {
        return debugPipeline;
    }

    public ServerMode serverMode() {
        return serverMode;
    }

    public boolean isBehindVelocity() {
        return serverMode == ServerMode.BEHIND_VELOCITY;
    }

    public boolean disableBackendCompression() {
        return disableBackendCompression;
    }

    public boolean allowBatchOnlyFallback() {
        return allowBatchOnlyFallback;
    }

    public SendMode sendMode() {
        return sendMode;
    }

    public int flushConsolidationThreshold() {
        return flushConsolidationThreshold;
    }

    public boolean broadcastCacheEnabled() {
        return broadcastCacheEnabled;
    }

    public int broadcastCacheMaxEntries() {
        return broadcastCacheMaxEntries;
    }

    public int broadcastCacheMaxBytes() {
        return broadcastCacheMaxBytes;
    }

    public boolean asyncSendEnabled() {
        return sendMode == SendMode.ASYNC_QUEUE;
    }

    public int queueSoftLimit() {
        return queueSoftLimit;
    }

    public int queueHardLimit() {
        return queueHardLimit;
    }

    public int queueFlushThreshold() {
        return queueFlushThreshold;
    }

    public int queueMaxPendingBytes() {
        return queueMaxPendingBytes;
    }

    public boolean isImmutableCustomPayload(String channelId) {
        return channelId != null && immutableCustomPayloads.contains(channelId.toLowerCase(Locale.ROOT));
    }

    public boolean standaloneRequired() {
        return standaloneRequired;
    }

    public int standaloneHandshakeTimeoutMs() {
        return standaloneHandshakeTimeoutMs;
    }

    public boolean largeSplitEnabled() {
        return largeSplitEnabled;
    }

    public boolean cdcCacheEnabled() {
        return cdcCacheEnabled;
    }

    public boolean cacheEnabled() {
        return cacheEnabled;
    }

    public int cacheMaxSlots() {
        return cacheMaxSlots;
    }

    public int cacheMaxBytes() {
        return cacheMaxBytes;
    }

    public int cacheMaxMb() {
        return cacheMaxBytes / (1024 * 1024);
    }

    public NetOptCodecConfig codecConfig() {
        return codecConfig;
    }

    private static int clamp(int v, int min, int max) {
        return Math.max(min, Math.min(max, v));
    }
}
