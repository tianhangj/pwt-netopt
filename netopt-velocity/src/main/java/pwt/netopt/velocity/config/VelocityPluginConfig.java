package pwt.netopt.velocity.config;

import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.config.SimpleToml;
import pwt.netopt.core.protocol.NetOptConstants;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * {@code plugins/pwt-netopt/config.toml} 无反射配置管理。
 */
public final class VelocityPluginConfig {
    public enum Policy {
        REQUIRED,
        OPTIONAL
    }

    private static final String DEFAULT_TOML = """
            # pwt-netopt Velocity 配置
            # 准入策略: REQUIRED（全服强制，仅白名单/权限玩家可回退原版）| OPTIONAL（全局允许回退原版）
            policy = "REQUIRED"
            optional-players = []
            optional-permission = "netopt.optional"
            admin-permission = "netopt.admin"
            kick-message = "<red>本服务器需要安装 pwt-netopt 模组（v1.x）以优化网络延迟与带宽。</red>"
            handshake-timeout-ms = 3000
            debug-pipeline = false

            [compression]
            enabled = true
            window-log = 20
            level = 3
            s2c-compress-threshold = 48
            c2s-compress-threshold = 256
            flush-threshold-bytes = 16384
            max-batch-bytes = 65536
            flush-interval-ms = 8
            # S2C 密度自适应动态微批：低密度/突发首包低至 min-ms（降尾延迟），高密度平滑升至 max-ms（保压缩比）
            adaptive-flush = true
            adaptive-flush-min-ms = 1
            adaptive-flush-max-ms = 8
            adaptive-flush-low-pps = 60
            adaptive-flush-high-pps = 400
            adaptive-flush-idle-gap-ms = 120
            # 默认由 adaptive-flush / flush-interval-ms + flush-threshold-bytes 控制微批合帧；
            # 仅当后端启用每 Tick 单次 flush 合并或追求极限最低延迟时再开启（开启后每次后端 TCP channelReadComplete 都会立即刷出批帧）
            backend-read-complete-flush = false
            # 默认关闭以避免上游逐包 channel.flush() 打碎微批合帧；仅在排查异常延迟时才需开启
            flush-on-channel-flush = false
            allow-batch-only-fallback = false
            # 以下旧配置项已废弃（流式 Zstd 不再中途降级压缩等级），保留以兼容旧配置文件
            # fast-level = 3
            # adaptive-fast-watermark-bytes = 2147483647
            max-frame-bytes = 8388608
            max-decompressed-bytes = 16777216

            [large-packet]
            # S2C 大小包分流与 FastCDC 块级去重（v3）：>= threshold-bytes 的大包走独立高压缩流，并拆分为内容定义分块复用会话缓存
            enabled = true
            threshold-bytes = 8192
            window-log = 20
            level = 6
            cdc-enabled = true
            cdc-min-chunk-bytes = 512
            cdc-avg-chunk-bytes = 2048
            cdc-max-chunk-bytes = 8192

            [cache]
            # S2C 会话内非对称单端 LRU 缓存（仅 Velocity 存元数据，客户端零哈希按 slotId 存取，支持 FastCDC 块级缓存）
            enabled = true
            max-slots = 16384
            max-cache-mb = 32
            min-entry-bytes = 256
            max-entry-bytes = 524288

            [stats]
            flush-interval-seconds = 60
            retention-days = 30
            """;

    private volatile Policy policy;
    private volatile Set<String> optionalPlayers; // 小写 UUID 或小写玩家名
    private volatile List<String> optionalPlayerRawList;
    private volatile String optionalPermission;
    private volatile String adminPermission;
    private volatile String kickMessage;
    private volatile int handshakeTimeoutMs;
    private volatile boolean debugPipeline;
    private volatile boolean backendReadCompleteFlush;
    private volatile boolean allowBatchOnlyFallback;
    private volatile NetOptCodecConfig codecConfig;
    private volatile int statsFlushIntervalSeconds;
    private volatile int statsRetentionDays;

    private final Path configPath;

    public VelocityPluginConfig(Path dataDirectory) {
        this.configPath = dataDirectory.resolve("config.toml");
    }

    public synchronized void load() throws IOException {
        SimpleToml toml = SimpleToml.loadOrCreate(configPath, DEFAULT_TOML);
        String policyRaw = toml.getString("policy", "REQUIRED").toUpperCase(Locale.ROOT);
        this.policy = "OPTIONAL".equals(policyRaw) ? Policy.OPTIONAL : Policy.REQUIRED;

        List<String> list = new ArrayList<>(toml.getStringList("optional-players"));
        this.optionalPlayerRawList = list;
        Set<String> normalized = new LinkedHashSet<>();
        for (String entry : list) {
            if (!entry.isBlank()) {
                normalized.add(entry.trim().toLowerCase(Locale.ROOT));
            }
        }
        this.optionalPlayers = Set.copyOf(normalized);

        this.optionalPermission = toml.getString("optional-permission", NetOptConstants.DEFAULT_OPTIONAL_PERMISSION);
        this.adminPermission = toml.getString("admin-permission", NetOptConstants.DEFAULT_ADMIN_PERMISSION);
        this.kickMessage = toml.getString("kick-message",
                "<red>本服务器需要安装 pwt-netopt 模组（v1.x）以优化网络延迟与带宽。</red>");
        this.handshakeTimeoutMs = Math.max(500, Math.min(15000, toml.getInt("handshake-timeout-ms", 3000)));
        this.debugPipeline = toml.getBoolean("debug-pipeline", false);

        boolean zstdEnabled = toml.getBoolean("compression.enabled", true) && ZstdNativeAvailability.isAvailable();
        int windowLog = clamp(
                toml.getInt("compression.window-log", NetOptConstants.DEFAULT_WINDOW_LOG),
                NetOptConstants.MIN_WINDOW_LOG,
                NetOptConstants.MAX_WINDOW_LOG
        );
        int level = clamp(toml.getInt("compression.level", NetOptConstants.DEFAULT_COMPRESSION_LEVEL), -5, 12);
        // 兼容旧配置文件中的 fast-level / adaptive-fast-watermark-bytes（静默忽略，不再中途降级压缩等级）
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
        int defaultAdaptiveMaxMs = Math.max(
                adaptiveMinMs,
                flushIntervalMs > 0 ? flushIntervalMs : NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS
        );
        int adaptiveMaxMs = clamp(
                toml.getInt("compression.adaptive-flush-max-ms", defaultAdaptiveMaxMs),
                adaptiveMinMs,
                100
        );
        int adaptiveLowPps = clamp(
                toml.getInt("compression.adaptive-flush-low-pps", NetOptConstants.DEFAULT_ADAPTIVE_LOW_DENSITY_PPS),
                1,
                100_000
        );
        int adaptiveHighPps = clamp(
                toml.getInt("compression.adaptive-flush-high-pps", NetOptConstants.DEFAULT_ADAPTIVE_HIGH_DENSITY_PPS),
                adaptiveLowPps,
                100_000
        );
        int adaptiveIdleGapMs = clamp(
                toml.getInt("compression.adaptive-flush-idle-gap-ms", NetOptConstants.DEFAULT_ADAPTIVE_IDLE_GAP_MS),
                1,
                1000
        );
        this.backendReadCompleteFlush = toml.getBoolean("compression.backend-read-complete-flush", false);
        boolean flushOnChannelFlush = toml.getBoolean("compression.flush-on-channel-flush", false);
        // P1 防卡死兜底：关闭自适应且未开启 flush-on-channel-flush 时，不允许 flush-interval-ms = 0；
        // 即使开启 backend-read-complete-flush 也无法覆盖 CONFIGURATION 阶段与代理自发控制帧，须保留 >= 1ms 安全兜底。
        if (!adaptiveFlushEnabled && flushIntervalMs <= 0 && !flushOnChannelFlush) {
            flushIntervalMs = 1;
        }
        NetOptCodecConfig.AdaptiveFlushConfig adaptiveFlush = adaptiveFlushEnabled
                ? new NetOptCodecConfig.AdaptiveFlushConfig(
                        true,
                        adaptiveMinMs,
                        adaptiveMaxMs,
                        adaptiveLowPps,
                        adaptiveHighPps,
                        adaptiveIdleGapMs
                )
                : NetOptCodecConfig.AdaptiveFlushConfig.DISABLED;

        this.allowBatchOnlyFallback = toml.getBoolean("compression.allow-batch-only-fallback", false);
        int maxFrameBytes = clamp(toml.getInt("compression.max-frame-bytes", NetOptConstants.DEFAULT_MAX_FRAME_BYTES), 65536, 32 * 1024 * 1024);
        int maxDecompressedBytes = clamp(toml.getInt("compression.max-decompressed-bytes", NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES), 65536, 64 * 1024 * 1024);
        int coreMaxFrameCap = Math.min(maxFrameBytes, NetOptConstants.DEFAULT_MAX_FRAME_BYTES);

        boolean largeEnabled = toml.getBoolean("large-packet.enabled", true);
        int largeThreshold = clamp(
                toml.getInt("large-packet.threshold-bytes", NetOptConstants.DEFAULT_LARGE_PACKET_THRESHOLD_BYTES),
                1024,
                coreMaxFrameCap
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
                65536
        );
        int cdcAvgChunk = clamp(
                toml.getInt("large-packet.cdc-avg-chunk-bytes", NetOptConstants.DEFAULT_CDC_AVG_CHUNK_BYTES),
                cdcMinChunk,
                65536
        );
        int cdcMaxChunk = clamp(
                toml.getInt("large-packet.cdc-max-chunk-bytes", NetOptConstants.DEFAULT_CDC_MAX_CHUNK_BYTES),
                cdcAvgChunk,
                coreMaxFrameCap
        );
        NetOptCodecConfig.LargePacketConfig largePacket = largeEnabled
                ? new NetOptCodecConfig.LargePacketConfig(
                        true,
                        largeThreshold,
                        largeWindowLog,
                        largeLevel,
                        cdcEnabled,
                        cdcMinChunk,
                        cdcAvgChunk,
                        cdcMaxChunk
                )
                : NetOptCodecConfig.LargePacketConfig.DISABLED;

        boolean cacheEnabled = toml.getBoolean("cache.enabled", true);
        int cacheMaxSlots = clamp(toml.getInt("cache.max-slots", NetOptConstants.DEFAULT_CDC_CACHE_MAX_SLOTS), 1, NetOptConstants.MAX_CACHE_SLOTS);
        int cacheMaxMb = clamp(toml.getInt("cache.max-cache-mb", NetOptConstants.DEFAULT_CACHE_MAX_BYTES / (1024 * 1024)), 1, 256);
        int cacheMaxBytes = cacheMaxMb * 1024 * 1024;
        int cacheEntryCap = Math.min(cacheMaxBytes, coreMaxFrameCap);
        int cacheMinEntry = clamp(toml.getInt("cache.min-entry-bytes", NetOptConstants.DEFAULT_CDC_CACHE_MIN_ENTRY_BYTES), 64, cacheEntryCap);
        int cacheMaxEntry = clamp(toml.getInt("cache.max-entry-bytes", NetOptConstants.DEFAULT_CACHE_MAX_ENTRY_BYTES), cacheMinEntry, cacheEntryCap);
        NetOptCodecConfig.SessionCacheConfig sessionCache = cacheEnabled
                ? NetOptCodecConfig.SessionCacheConfig.of(cacheMaxSlots, cacheMaxBytes, cacheMinEntry, cacheMaxEntry)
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
                maxFrameBytes,
                maxDecompressedBytes,
                flushOnChannelFlush,
                sessionCache,
                largePacket,
                adaptiveFlush,
                this.backendReadCompleteFlush
        );

        this.statsFlushIntervalSeconds = clamp(toml.getInt("stats.flush-interval-seconds", 60), 5, 3600);
        this.statsRetentionDays = clamp(toml.getInt("stats.retention-days", 30), 1, 365);
    }

    public synchronized boolean addOptionalPlayer(String playerOrUuid) throws IOException {
        String trimmed = playerOrUuid.trim();
        if (trimmed.isEmpty()) {
            return false;
        }
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if (optionalPlayers.contains(lower)) {
            return false;
        }
        List<String> updatedList = new ArrayList<>(optionalPlayerRawList);
        updatedList.add(trimmed);
        Set<String> updatedSet = new LinkedHashSet<>(optionalPlayers);
        updatedSet.add(lower);
        this.optionalPlayerRawList = updatedList;
        this.optionalPlayers = Set.copyOf(updatedSet);
        persistOptionalPlayers();
        return true;
    }

    public synchronized boolean removeOptionalPlayer(String playerOrUuid) throws IOException {
        String lower = playerOrUuid.trim().toLowerCase(Locale.ROOT);
        if (!optionalPlayers.contains(lower)) {
            return false;
        }
        List<String> updatedList = new ArrayList<>();
        for (String item : optionalPlayerRawList) {
            if (!item.trim().toLowerCase(Locale.ROOT).equals(lower)) {
                updatedList.add(item);
            }
        }
        Set<String> updatedSet = new LinkedHashSet<>(optionalPlayers);
        updatedSet.remove(lower);
        this.optionalPlayerRawList = updatedList;
        this.optionalPlayers = Set.copyOf(updatedSet);
        persistOptionalPlayers();
        return true;
    }

    private void persistOptionalPlayers() throws IOException {
        String formatted = "optional-players = " + SimpleToml.formatStringList(optionalPlayerRawList);
        if (!Files.exists(configPath)) {
            Files.createDirectories(configPath.getParent());
            Files.writeString(configPath, DEFAULT_TOML.replace("optional-players = []", formatted), StandardCharsets.UTF_8);
            return;
        }
        String content = Files.readString(configPath, StandardCharsets.UTF_8);
        String[] lines = content.split("\\r?\\n", -1);
        StringBuilder out = new StringBuilder();
        boolean replaced = false;
        for (int i = 0; i < lines.length; i++) {
            String trimmed = lines[i].trim();
            if (!replaced && trimmed.startsWith("optional-players") && trimmed.contains("=")) {
                out.append(formatted);
                replaced = true;
                // 跳过多行数组剩余行
                if (trimmed.contains("[") && !trimmed.contains("]")) {
                    while (i + 1 < lines.length && !lines[i + 1].contains("]")) {
                        i++;
                    }
                    if (i + 1 < lines.length) {
                        i++;
                    }
                }
            } else {
                out.append(lines[i]);
            }
            if (i < lines.length - 1) {
                out.append('\n');
            }
        }
        if (!replaced) {
            out.append('\n').append(formatted).append('\n');
        }
        Files.writeString(configPath, out.toString(), StandardCharsets.UTF_8);
    }

    public boolean isOptionalPlayer(UUID uuid, String username) {
        Set<String> set = optionalPlayers;
        if (uuid != null && set.contains(uuid.toString().toLowerCase(Locale.ROOT))) {
            return true;
        }
        return username != null && set.contains(username.toLowerCase(Locale.ROOT));
    }

    public Policy policy() {
        return policy;
    }

    public List<String> optionalPlayers() {
        return List.copyOf(optionalPlayerRawList);
    }

    public String optionalPermission() {
        return optionalPermission;
    }

    public String adminPermission() {
        return adminPermission;
    }

    public String kickMessage() {
        return kickMessage;
    }

    public int handshakeTimeoutMs() {
        return handshakeTimeoutMs;
    }

    public boolean debugPipeline() {
        return debugPipeline;
    }

    public boolean backendReadCompleteFlush() {
        return backendReadCompleteFlush;
    }

    public boolean allowBatchOnlyFallback() {
        return allowBatchOnlyFallback;
    }

    public NetOptCodecConfig codecConfig() {
        return codecConfig;
    }

    public int statsFlushIntervalSeconds() {
        return statsFlushIntervalSeconds;
    }

    public int statsRetentionDays() {
        return statsRetentionDays;
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }
}
