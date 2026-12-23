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
            window-log = 16
            level = 1
            fast-level = -1
            s2c-compress-threshold = 48
            c2s-compress-threshold = 256
            flush-threshold-bytes = 16384
            max-batch-bytes = 65536
            flush-interval-ms = 8
            flush-on-channel-flush = false
            adaptive-fast-watermark-bytes = 49152
            max-frame-bytes = 8388608
            max-decompressed-bytes = 16777216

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
        int windowLog = clamp(toml.getInt("compression.window-log", NetOptConstants.DEFAULT_WINDOW_LOG), 10, 24);
        int level = clamp(toml.getInt("compression.level", NetOptConstants.DEFAULT_COMPRESSION_LEVEL), -5, 12);
        int fastLevel = clamp(toml.getInt("compression.fast-level", NetOptConstants.FAST_COMPRESSION_LEVEL), -5, 5);
        int s2cThreshold = clamp(toml.getInt("compression.s2c-compress-threshold", NetOptConstants.DEFAULT_S2C_COMPRESS_THRESHOLD), 0, 65536);
        int c2sThreshold = clamp(toml.getInt("compression.c2s-compress-threshold", NetOptConstants.DEFAULT_C2S_COMPRESS_THRESHOLD), 0, 65536);
        int maxBatchBytes = clamp(toml.getInt("compression.max-batch-bytes", NetOptConstants.DEFAULT_MAX_BATCH_BYTES), 1024, 1024 * 1024);
        int flushThreshold = clamp(toml.getInt("compression.flush-threshold-bytes", NetOptConstants.DEFAULT_FLUSH_THRESHOLD_BYTES), 1024, maxBatchBytes);
        int flushIntervalMs = clamp(toml.getInt("compression.flush-interval-ms", NetOptConstants.DEFAULT_FLUSH_INTERVAL_MS), 0, 100);
        boolean flushOnChannelFlush = toml.getBoolean("compression.flush-on-channel-flush", false);
        int adaptiveWatermark = clamp(toml.getInt("compression.adaptive-fast-watermark-bytes", NetOptConstants.DEFAULT_ADAPTIVE_FAST_WATERMARK_BYTES), 1024, maxBatchBytes);
        int maxFrameBytes = clamp(toml.getInt("compression.max-frame-bytes", NetOptConstants.DEFAULT_MAX_FRAME_BYTES), 65536, 32 * 1024 * 1024);
        int maxDecompressedBytes = clamp(toml.getInt("compression.max-decompressed-bytes", NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES), 65536, 64 * 1024 * 1024);

        this.codecConfig = new NetOptCodecConfig(
                zstdEnabled,
                true,
                windowLog,
                level,
                fastLevel,
                s2cThreshold,
                c2sThreshold,
                flushThreshold,
                maxBatchBytes,
                flushIntervalMs,
                adaptiveWatermark,
                maxFrameBytes,
                maxDecompressedBytes,
                flushOnChannelFlush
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
