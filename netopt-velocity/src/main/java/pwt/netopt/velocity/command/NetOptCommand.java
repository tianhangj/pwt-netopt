package pwt.netopt.velocity.command;

import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.command.SimpleCommand;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.format.NamedTextColor;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.pipeline.NetOptSession;
import pwt.netopt.velocity.stats.RollingTrafficWindow;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * {@code /netopt} 状态查看（所有玩家可用）与管理统计指令（管理员权限 {@code netopt.admin}）：
 * <ul>
 *   <li><b>公共指令（所有玩家可用）</b>：
 *     <ul>
 *       <li>{@code /netopt} / {@code /netopt status}：查看自己与服务器整体的状态及 1m/5m/1h 实时流量指标</li>
 *       <li>{@code /netopt status me} / {@code /netopt me}：仅查看自己的状态与 1m/5m/1h 实时指标</li>
 *       <li>{@code /netopt status server} / {@code /netopt server}：仅查看服务器整体状态与 1m/5m/1h 实时指标</li>
 *       <li>{@code /netopt help}：查看可用指令说明</li>
 *     </ul>
 *   </li>
 *   <li><b>管理指令（需 {@code netopt.admin} 或控制台）</b>：
 *     {@code status <玩家名>}、{@code allow}、{@code revoke}、{@code reload}、{@code stats}、{@code top}、{@code player}、{@code export}、{@code flush}
 *   </li>
 * </ul>
 */
public final class NetOptCommand implements SimpleCommand {
    private static final List<String> PUBLIC_SUBCOMMANDS = List.of("status", "me", "server", "help");
    private static final List<String> ADMIN_SUBCOMMANDS = List.of(
            "status", "me", "server", "stats", "top", "player", "allow", "revoke", "reload", "export", "flush", "help"
    );

    private final Object plugin;
    private final ProxyServer proxy;
    private final VelocityPluginConfig config;
    private final TrafficAggregator aggregator;
    private final SqliteTrafficStorage storage;
    private final Map<UUID, NetOptSession> sessions;
    private final Path exportDir;

    public NetOptCommand(Object plugin,
                         ProxyServer proxy,
                         VelocityPluginConfig config,
                         TrafficAggregator aggregator,
                         SqliteTrafficStorage storage,
                         Map<UUID, NetOptSession> sessions,
                         Path exportDir) {
        this.plugin = plugin;
        this.proxy = proxy;
        this.config = config;
        this.aggregator = aggregator;
        this.storage = storage;
        this.sessions = sessions;
        this.exportDir = exportDir;
    }

    /**
     * 允许所有玩家使用 {@code /netopt} 查看自己及服务器整体状态；管理子指令在 {@link #execute} 中校验权限。
     */
    @Override
    public boolean hasPermission(Invocation invocation) {
        return true;
    }

    private boolean isAdmin(CommandSource src) {
        if (!(src instanceof Player)) {
            return true;
        }
        return src.hasPermission(config.adminPermission());
    }

    @Override
    public List<String> suggest(Invocation invocation) {
        CommandSource src = invocation.source();
        boolean admin = isAdmin(src);
        String[] args = invocation.arguments();
        if (args.length <= 1) {
            String prefix = args.length == 0 ? "" : args[0].toLowerCase(Locale.ROOT);
            List<String> pool = admin ? ADMIN_SUBCOMMANDS : PUBLIC_SUBCOMMANDS;
            return pool.stream().filter(s -> s.startsWith(prefix)).toList();
        }
        String sub = args[0].toLowerCase(Locale.ROOT);
        if (args.length == 2 && "status".equals(sub)) {
            String prefix = args[1].toLowerCase(Locale.ROOT);
            List<String> options = new ArrayList<>();
            options.add("me");
            options.add("server");
            if (admin) {
                for (Player p : proxy.getAllPlayers()) {
                    options.add(p.getUsername());
                }
            }
            return options.stream().filter(s -> s.toLowerCase(Locale.ROOT).startsWith(prefix)).toList();
        }
        return List.of();
    }

    @Override
    public void execute(Invocation invocation) {
        CommandSource src = invocation.source();
        String[] args = invocation.arguments();
        boolean admin = isAdmin(src);

        if (args.length == 0) {
            if (src instanceof Player && !admin) {
                handleStatus(src, new String[]{"status"}, false);
            } else {
                sendHelp(src, admin);
            }
            return;
        }

        String sub = args[0].toLowerCase(Locale.ROOT);
        // 公共只读状态与帮助直接执行（纯内存 O(1) 读取，无 I/O）
        switch (sub) {
            case "status" -> {
                handleStatus(src, args, admin);
                return;
            }
            case "me" -> {
                handleStatus(src, new String[]{"status", "me"}, admin);
                return;
            }
            case "server" -> {
                handleStatus(src, new String[]{"status", "server"}, admin);
                return;
            }
            case "help" -> {
                sendHelp(src, admin);
                return;
            }
            default -> {
            }
        }

        if (!admin) {
            src.sendMessage(Component.text("[pwt-netopt] 你没有权限执行管理指令（需要权限: " + config.adminPermission()
                    + "）。普通玩家可使用 /netopt status [me|server] 查看实时状态。", NamedTextColor.RED));
            return;
        }

        proxy.getScheduler().buildTask(plugin, () -> {
            try {
                switch (sub) {
                    case "allow" -> handleAllow(src, args);
                    case "revoke" -> handleRevoke(src, args);
                    case "reload" -> {
                        config.load();
                        NetOptCodecConfig codec = config.codecConfig();
                        NetOptCodecConfig.SessionCacheConfig sc = codec.sessionCache();
                        NetOptCodecConfig.LargePacketConfig lc = codec.largePacket();
                        NetOptCodecConfig.AdaptiveFlushConfig af = codec.adaptiveFlush();
                        String zstdDetail = lc.enabled()
                                ? String.format("小包 l%d / 大包 w%d l%d%s",
                                        codec.compressionLevel(),
                                        lc.windowLog(),
                                        lc.compressionLevel(),
                                        lc.cdcEnabled() ? " + CDC" : "")
                                : String.format("小包 w%d l%d (大包分流禁用)", codec.windowLog(), codec.compressionLevel());
                        String flushDetail = af.enabled()
                                ? String.format("动态合帧 %d-%dms", af.minIntervalMs(), af.maxIntervalMs())
                                : String.format("固定合帧 %dms", codec.flushIntervalMs());
                        src.sendMessage(Component.text("[pwt-netopt] 配置已重新加载 (policy=" + config.policy()
                                + ", " + zstdDetail
                                + ", " + flushDetail
                                + ", 缓存=" + (sc.enabled()
                                        ? sc.maxSlots() + "槽/" + (sc.maxCacheBytes() / (1024 * 1024)) + "MB"
                                        : "禁用")
                                + ")。", NamedTextColor.GREEN));
                    }
                    case "flush" -> {
                        TrafficAggregator.FlushResult res = aggregator.flushToDatabase();
                        if (res.success()) {
                            src.sendMessage(Component.text(
                                    "[pwt-netopt] 内存统计已立即刷盘到 SQLite（提交 " + res.flushedRows() + " 条）。",
                                    NamedTextColor.GREEN));
                        } else {
                            src.sendMessage(Component.text(
                                    "[pwt-netopt] 刷盘到 SQLite 失败: " + res.errorMessage()
                                            + "（已保留 " + res.pendingRows() + " 条待重传，下次刷盘将自动重试）。",
                                    NamedTextColor.RED));
                        }
                    }
                    case "stats" -> {
                        String server = args.length >= 2 ? args[1] : "all";
                        int hours = args.length >= 3 ? parseHours(args[2], 24) : 24;
                        warnIfFlushFailed(src, aggregator.flushToDatabase());
                        List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryModeComparison(server, sinceHour(hours));
                        renderComparison(src, "NETOPT vs VANILLA 对比 [" + server + "] (最近 " + hours + " 小时)", rows);
                    }
                    case "top" -> {
                        String server = args.length >= 2 ? args[1] : "all";
                        int hours = args.length >= 3 ? parseHours(args[2], 24) : 24;
                        warnIfFlushFailed(src, aggregator.flushToDatabase());
                        List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryTopPlayers(server, sinceHour(hours), 10);
                        renderComparison(src, "Top 10 耗流玩家 [" + server + "] (最近 " + hours + " 小时)", rows);
                    }
                    case "player" -> {
                        if (args.length < 2) {
                            src.sendMessage(Component.text("用法: /netopt player <玩家名> [小时数]", NamedTextColor.YELLOW));
                            return;
                        }
                        int hours = args.length >= 3 ? parseHours(args[2], 24) : 24;
                        warnIfFlushFailed(src, aggregator.flushToDatabase());
                        List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryPlayerStats(args[1], sinceHour(hours));
                        renderComparison(src, "玩家 " + args[1] + " 流量统计 (最近 " + hours + " 小时)", rows);
                    }
                    case "export" -> {
                        int hours = args.length >= 2 ? parseHours(args[1], 24) : 24;
                        warnIfFlushFailed(src, aggregator.flushToDatabase());
                        Path csv = storage.exportCsv(exportDir, sinceHour(hours));
                        src.sendMessage(Component.text("[pwt-netopt] 已导出 CSV: " + csv.toAbsolutePath(), NamedTextColor.GREEN));
                    }
                    default -> sendHelp(src, true);
                }
            } catch (Exception e) {
                src.sendMessage(Component.text("[pwt-netopt] 执行失败: " + e.getMessage(), NamedTextColor.RED));
            }
        }).schedule();
    }

    private void handleAllow(CommandSource src, String[] args) throws Exception {
        if (args.length < 2) {
            src.sendMessage(Component.text("用法: /netopt allow <玩家名|UUID>", NamedTextColor.YELLOW));
            return;
        }
        String target = args[1];
        boolean added = config.addOptionalPlayer(target);
        src.sendMessage(Component.text(
                added ? "[pwt-netopt] 已将 " + target + " 加入 optional-players 豁免列表并保存。"
                        : "[pwt-netopt] " + target + " 已在豁免列表中。",
                added ? NamedTextColor.GREEN : NamedTextColor.YELLOW
        ));
    }

    private void handleRevoke(CommandSource src, String[] args) throws Exception {
        if (args.length < 2) {
            src.sendMessage(Component.text("用法: /netopt revoke <玩家名|UUID>", NamedTextColor.YELLOW));
            return;
        }
        String target = args[1];
        boolean removed = config.removeOptionalPlayer(target);
        src.sendMessage(Component.text(
                removed ? "[pwt-netopt] 已从 optional-players 移除 " + target + " 并保存。"
                        : "[pwt-netopt] 未在豁免列表中找到 " + target + "。",
                removed ? NamedTextColor.GREEN : NamedTextColor.YELLOW
        ));
    }

    private void handleStatus(CommandSource src, String[] args, boolean admin) {
        if (args.length >= 2) {
            String target = args[1];
            if ("me".equalsIgnoreCase(target) || "self".equalsIgnoreCase(target)) {
                if (src instanceof Player p) {
                    renderPlayerStatus(src, p, true);
                } else {
                    src.sendMessage(Component.text("[pwt-netopt] 控制台无个人会话，已改为展示服务器整体状态。", NamedTextColor.YELLOW));
                    renderServerStatus(src);
                }
                return;
            }
            if ("server".equalsIgnoreCase(target) || "all".equalsIgnoreCase(target)) {
                renderServerStatus(src);
                return;
            }
            // 查询指定玩家：允许玩家查自己，查他人需要管理员权限
            if (src instanceof Player self && self.getUsername().equalsIgnoreCase(target)) {
                renderPlayerStatus(src, self, true);
                return;
            }
            if (!admin) {
                src.sendMessage(Component.text("[pwt-netopt] 普通玩家仅可查看自己或服务器整体状态：/netopt status [me|server]", NamedTextColor.RED));
                return;
            }
            Optional<Player> opt = proxy.getPlayer(target);
            if (opt.isEmpty()) {
                src.sendMessage(Component.text("[pwt-netopt] 玩家不在线: " + target, NamedTextColor.YELLOW));
                return;
            }
            renderPlayerStatus(src, opt.get(), false);
            return;
        }

        // 无参数 /netopt status：玩家同屏展示「我的状态 + 服务器整体状态」，控制台展示「服务器整体状态」
        if (src instanceof Player p) {
            renderPlayerStatus(src, p, true);
        }
        renderServerStatus(src);
    }

    private void renderPlayerStatus(CommandSource src, Player p, boolean isSelf) {
        NetOptSession s = sessions.get(p.getUniqueId());
        String title = isSelf
                ? "=== 我的 NetOpt 状态 (" + p.getUsername() + ") ==="
                : "=== 玩家 NetOpt 状态 (" + p.getUsername() + ") ===";
        src.sendMessage(Component.text(title, NamedTextColor.GOLD));
        if (s == null) {
            src.sendMessage(Component.text("当前无活跃 NetOpt 会话记录。", NamedTextColor.GRAY));
        } else {
            NetOptSession.NegotiationSnapshot snap = s.negotiationSnapshot();
            NetOptCodecConfig.SessionCacheConfig sc = s.negotiatedSessionCache();
            String cacheDetail = sc.enabled()
                    ? String.format(" | 缓存=%d槽/%dMB", sc.maxSlots(), sc.maxCacheBytes() / (1024 * 1024))
                    : "";
            String codecDetail = "";
            if (s.state() == NetOptSession.State.ACTIVE && snap != null) {
                NetOptCodecConfig.LargePacketConfig lc = snap.codecConfig().largePacket();
                boolean hasLarge = (s.acceptedCaps() & NetOptConstants.CAP_LARGE_SPLIT) != 0 && lc.enabled();
                boolean hasCdc = (s.acceptedCaps() & NetOptConstants.CAP_CDC_CACHE) != 0 && hasLarge && sc.enabled() && lc.cdcEnabled();
                String largeDetail = hasLarge
                        ? String.format(" / 大包 w%d l%d%s", snap.announcedLargeWindowLog(), lc.compressionLevel(), hasCdc ? " CDC" : "")
                        : "";
                codecDetail = String.format(" | 小包 w%d(%s) l%d%s%s",
                        snap.announcedWindowLog(),
                        formatBytes(1L << snap.announcedWindowLog()),
                        snap.codecConfig().compressionLevel(),
                        largeDetail,
                        cacheDetail);
            }
            src.sendMessage(Component.text(String.format(
                    "协议=%s | 状态=%s | 子服=%s | caps=0x%02X%s",
                    s.protocolMode(), s.state(), s.currentServerName(), s.acceptedCaps(), codecDetail
            ), s.state() == NetOptSession.State.ACTIVE ? NamedTextColor.GREEN : NamedTextColor.AQUA));
        }
        renderLiveWindows(src, aggregator.playerLiveSummary(p.getUniqueId().toString()));
    }

    private void renderServerStatus(CommandSource src) {
        long netoptCount = sessions.values().stream().filter(s -> s.state() == NetOptSession.State.ACTIVE).count();
        long vanillaCount = sessions.values().stream().filter(s -> s.state() == NetOptSession.State.VANILLA_FALLBACK).count();
        NetOptCodecConfig codec = config.codecConfig();
        NetOptCodecConfig.SessionCacheConfig sc = codec.sessionCache();
        NetOptCodecConfig.LargePacketConfig lc = codec.largePacket();
        NetOptCodecConfig.AdaptiveFlushConfig af = codec.adaptiveFlush();
        String cacheInfo = sc.enabled()
                ? String.format("启用(%d槽/%dMB)", sc.maxSlots(), sc.maxCacheBytes() / (1024 * 1024))
                : "禁用";
        String zstdDetail = lc.enabled()
                ? String.format("小包 l%d / 大包 w%d l%d | CDC=%s",
                        codec.compressionLevel(),
                        lc.windowLog(),
                        lc.compressionLevel(),
                        lc.cdcEnabled() && sc.enabled() ? "启用" : "禁用")
                : String.format("小包 w%d(%s) l%d | 大包分流=禁用",
                        codec.windowLog(),
                        formatBytes(1L << codec.windowLog()),
                        codec.compressionLevel());
        String flushInfo = af.enabled()
                ? String.format("动态合帧 %d-%dms", af.minIntervalMs(), af.maxIntervalMs())
                : String.format("固定合帧 %dms", codec.flushIntervalMs());
        src.sendMessage(Component.text("=== 服务器整体 NetOpt 状态 ===", NamedTextColor.GOLD));
        src.sendMessage(Component.text(String.format(
                "策略=%s | Zstd=%s (%s) | %s | 缓存=%s | 在线=%d (NETOPT=%d, VANILLA=%d)",
                config.policy(),
                ZstdNativeAvailability.isAvailable() && codec.zstdEnabled() ? "启用" : "禁用",
                zstdDetail,
                flushInfo,
                cacheInfo,
                sessions.size(), netoptCount, vanillaCount
        ), NamedTextColor.AQUA));
        int pendingRows = aggregator.pendingFlushRowCount();
        long failedFlushes = aggregator.failedFlushCount();
        if (pendingRows > 0 || failedFlushes > 0) {
            src.sendMessage(Component.text(String.format(
                    "⚠ SQLite 刷盘告警: 历史失败 %,d 次 | 当前待重传 %,d 条（将在下次刷盘自动重试）",
                    failedFlushes, pendingRows
            ), NamedTextColor.YELLOW));
        }
        renderLiveWindows(src, aggregator.serverLiveSummary());
    }

    private static void renderLiveWindows(CommandSource src, TrafficAggregator.LiveWindowSummary summary) {
        renderWindowLine(src, "1m", summary.m1());
        renderWindowLine(src, "5m", summary.m5());
        renderWindowLine(src, "1h", summary.h1());
    }

    private static void renderWindowLine(CommandSource src, String label, RollingTrafficWindow.WindowSnapshot snap) {
        if (snap.totalPackets() == 0 && snap.totalWire() == 0 && snap.totalRaw() == 0) {
            src.sendMessage(Component.text(
                    String.format("• [%s] 暂无流量记录", label),
                    NamedTextColor.GRAY
            ));
            return;
        }
        String frameInfo = snap.s2cFrames() > 0
                ? String.format(", 均 %.1f 包/帧", snap.avgPacketsPerFrame())
                : "";
        String compInfo = snap.totalRaw() > 0
                ? String.format("压缩率 %.1f%% (较未压缩原包省 %.1f%%)", snap.compressionRatioPct(), snap.savePct())
                : "压缩率 N/A";

        String cacheInfo = "";
        if (snap.s2cCacheCandidates() > 0 || snap.s2cCacheHits() > 0 || snap.s2cCacheEvictions() > 0) {
            String evictInfo = snap.s2cCacheEvictions() > 0
                    ? String.format(", 驱逐 %,d", snap.s2cCacheEvictions())
                    : "";
            if (snap.s2cCacheCandidateBytes() > 0) {
                cacheInfo = String.format(" | 缓存命中 %,d次/%s (候选命中率 %.1f%%, 占原包 %.1f%%%s)",
                        snap.s2cCacheHits(),
                        formatBytes(snap.s2cCacheHitBytes()),
                        snap.s2cCandidateHitRatePct(),
                        snap.s2cCacheHitRatePct(),
                        evictInfo);
            } else {
                cacheInfo = String.format(" | 缓存命中 %,d次/%s (占原包 %.1f%%%s)",
                        snap.s2cCacheHits(),
                        formatBytes(snap.s2cCacheHitBytes()),
                        snap.s2cCacheHitRatePct(),
                        evictInfo);
            }
        }

        String line1 = String.format(
                "• [%s] 流量 %s (原 %s, 下行 %s / 上行 %s) | 包数 %,d (下行 %,d / 上行 %,d%s)",
                label,
                formatBytes(snap.totalWire()),
                formatBytes(snap.totalRaw()),
                formatBytes(snap.s2cWire()),
                formatBytes(snap.c2sWire()),
                snap.totalPackets(),
                snap.s2cPackets(),
                snap.c2sPackets(),
                frameInfo
        );
        String line2 = String.format(
                "   平均速率 %s (%.1f pkt/s) | 峰值速率 %s (%,d pkt/s) | %s%s",
                formatRate(snap.avgWireBytesPerSec()),
                snap.avgPacketsPerSec(),
                formatRate(snap.peakWireBytesPerSec()),
                snap.peakPacketsPerSec(),
                compInfo,
                cacheInfo
        );
        src.sendMessage(Component.text(line1, NamedTextColor.WHITE));
        src.sendMessage(Component.text(line2, NamedTextColor.GRAY));
    }

    private static void renderComparison(CommandSource src, String title, List<SqliteTrafficStorage.ModeSummaryRow> rows) {
        src.sendMessage(Component.text("=== " + title + " ===", NamedTextColor.GOLD));
        if (rows.isEmpty()) {
            src.sendMessage(Component.text("暂无记录。", NamedTextColor.GRAY));
            return;
        }
        SqliteTrafficStorage.ModeSummaryRow netoptRow = null;
        SqliteTrafficStorage.ModeSummaryRow vanillaRow = null;
        for (SqliteTrafficStorage.ModeSummaryRow r : rows) {
            if ("NETOPT".equals(r.protocolMode()) && "NETOPT".equals(r.label())) {
                netoptRow = r;
            } else if ("VANILLA".equals(r.protocolMode()) && "VANILLA".equals(r.label())) {
                vanillaRow = r;
            }
            String rateStr;
            if (r.rateReliable()) {
                rateStr = String.format(" | 人均 %.2f KB/s", (r.s2cWire() / 1024.0) / r.activeSec());
            } else if (r.unattributedActiveSec() > 0) {
                rateStr = " | 速率已隐藏(含历史混合时长)";
            } else {
                rateStr = "";
            }
            String frameStr = r.s2cFrames() > 0
                    ? String.format(" | 均 %.1f 包/帧", r.avgPktsPerFrame())
                    : "";
            String cacheStr = "";
            if ("NETOPT".equals(r.protocolMode())
                    || r.s2cCacheHits() > 0
                    || r.s2cCacheCandidates() > 0
                    || r.s2cCacheEvictions() > 0) {
                String evictStr = r.s2cCacheEvictions() > 0
                        ? String.format(", 驱逐 %,d", r.s2cCacheEvictions())
                        : "";
                if (r.s2cCacheCandidateBytes() > 0) {
                    cacheStr = String.format(" | 缓存命中 %,d次/%s (候选命中率 %.1f%%, 占原包 %.1f%%%s)",
                            r.s2cCacheHits(),
                            formatBytes(r.s2cCacheHitBytes()),
                            r.s2cCandidateHitRatePct(),
                            r.s2cCacheHitRatePct(),
                            evictStr);
                } else {
                    cacheStr = String.format(" | 缓存命中 %,d次/%s (占原包 %.1f%%%s)",
                            r.s2cCacheHits(),
                            formatBytes(r.s2cCacheHitBytes()),
                            r.s2cCacheHitRatePct(),
                            evictStr);
                }
            }
            String line = String.format("• %s [%s] | 下行 %s (原包%s, 较未压缩原包省 %.1f%%) [%d包/%d帧%s]%s%s | 上行 %s [%d包]",
                    r.label(),
                    r.protocolMode(),
                    formatBytes(r.s2cWire()),
                    formatBytes(r.s2cRaw()),
                    r.s2cSavePct(),
                    r.s2cPackets(),
                    r.s2cFrames(),
                    frameStr,
                    cacheStr,
                    rateStr,
                    formatBytes(r.c2sWire()),
                    r.c2sPackets());
            src.sendMessage(Component.text(line, "NETOPT".equals(r.protocolMode()) ? NamedTextColor.GREEN : NamedTextColor.AQUA));
        }
        if (netoptRow != null && vanillaRow != null
                && netoptRow.s2cRaw() > 0 && vanillaRow.s2cRaw() > 0 && vanillaRow.s2cWire() > 0) {
            double netoptRatio = (double) netoptRow.s2cWire() / netoptRow.s2cRaw();
            double vanillaRatio = (double) vanillaRow.s2cWire() / vanillaRow.s2cRaw();
            double relSavePct = (1.0 - netoptRatio / vanillaRatio) * 100.0;
            StringBuilder cmp = new StringBuilder(String.format(
                    "↳ 相对 VANILLA 省 %.1f%% (压缩后体积比 %.2f%% vs %.2f%%)",
                    relSavePct, netoptRatio * 100.0, vanillaRatio * 100.0));
            if (netoptRow.rateReliable() && vanillaRow.rateReliable()) {
                double netoptKbps = (netoptRow.s2cWire() / 1024.0) / netoptRow.activeSec();
                double vanillaKbps = (vanillaRow.s2cWire() / 1024.0) / vanillaRow.activeSec();
                if (vanillaKbps > 0) {
                    double kbpsSavePct = (1.0 - netoptKbps / vanillaKbps) * 100.0;
                    cmp.append(String.format(" | 人均速率 %.2f vs %.2f KB/s (%.1f%%)",
                            netoptKbps, vanillaKbps, kbpsSavePct));
                }
            } else if (netoptRow.unattributedActiveSec() > 0 || vanillaRow.unattributedActiveSec() > 0) {
                cmp.append(" | 人均速率对比已隐藏(含历史混合时长)");
            }
            src.sendMessage(Component.text(cmp.toString(), NamedTextColor.YELLOW));
        }
    }

    private static void warnIfFlushFailed(CommandSource src, TrafficAggregator.FlushResult res) {
        if (!res.success()) {
            src.sendMessage(Component.text(
                    "[pwt-netopt] ⚠ 刷盘到 SQLite 失败: " + res.errorMessage()
                            + "（待重传 " + res.pendingRows() + " 条），下方数据可能落后于实时统计。",
                    NamedTextColor.YELLOW));
        }
    }

    private static void sendHelp(CommandSource src, boolean admin) {
        src.sendMessage(Component.text("=== pwt-netopt 指令 ===", NamedTextColor.GOLD));
        src.sendMessage(Component.text("/netopt status [me|server] - 查看自己与服务器整体的实时状态与 1m/5m/1h 流量统计", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt me - 仅查看自己的状态与 1m/5m/1h 统计", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt server - 仅查看服务器整体状态与 1m/5m/1h 统计", NamedTextColor.WHITE));
        if (admin) {
            src.sendMessage(Component.text("/netopt status <玩家名> - 查看指定在线玩家状态与 1m/5m/1h 统计", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt allow <玩家名|UUID> - 加入豁免名单（允许原版回退）", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt revoke <玩家名|UUID> - 移除豁免名单", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt reload - 重载配置", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt stats [子服|all] [小时数] - 对比 NETOPT 与 VANILLA", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt top [子服|all] [小时数] - Top 10 耗流玩家", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt player <玩家名> [小时数] - 指定玩家历史统计", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt export [小时数] - 导出 CSV", NamedTextColor.AQUA));
            src.sendMessage(Component.text("/netopt flush - 立即刷盘 SQLite", NamedTextColor.AQUA));
        }
    }

    private static long sinceHour(int hours) {
        return TrafficAggregator.currentHourTs() - Math.max(0, hours - 1) * 3600L;
    }

    private static int parseHours(String arg, int fallback) {
        try {
            return Math.max(1, Integer.parseInt(arg.replace("h", "").trim()));
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private static String formatBytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        double kb = bytes / 1024.0;
        if (kb < 1024) return String.format(Locale.ROOT, "%.1f KB", kb);
        double mb = kb / 1024.0;
        if (mb < 1024) return String.format(Locale.ROOT, "%.2f MB", mb);
        return String.format(Locale.ROOT, "%.2f GB", mb / 1024.0);
    }

    private static String formatRate(double bytesPerSec) {
        if (bytesPerSec < 1024.0) return String.format(Locale.ROOT, "%.0f B/s", bytesPerSec);
        double kb = bytesPerSec / 1024.0;
        if (kb < 1024.0) return String.format(Locale.ROOT, "%.1f KB/s", kb);
        return String.format(Locale.ROOT, "%.2f MB/s", kb / 1024.0);
    }
}
