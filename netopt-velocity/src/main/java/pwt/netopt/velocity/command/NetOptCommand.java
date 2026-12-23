package pwt.netopt.velocity.command;

import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.command.SimpleCommand;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.format.NamedTextColor;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.pipeline.NetOptSession;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * {@code /netopt} 管理与流量统计指令：
 * <ul>
 *   <li>{@code /netopt allow <player>}</li>
 *   <li>{@code /netopt revoke <player>}</li>
 *   <li>{@code /netopt reload}</li>
 *   <li>{@code /netopt status [player]}</li>
 *   <li>{@code /netopt stats [server|all] [hours]}</li>
 *   <li>{@code /netopt top [server|all] [hours]}</li>
 *   <li>{@code /netopt player <name> [hours]}</li>
 *   <li>{@code /netopt export [hours]}</li>
 *   <li>{@code /netopt flush}</li>
 * </ul>
 */
public final class NetOptCommand implements SimpleCommand {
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

    @Override
    public boolean hasPermission(Invocation invocation) {
        CommandSource src = invocation.source();
        if (!(src instanceof Player)) {
            return true;
        }
        return src.hasPermission(config.adminPermission());
    }

    @Override
    public void execute(Invocation invocation) {
        CommandSource src = invocation.source();
        String[] args = invocation.arguments();
        if (args.length == 0) {
            sendHelp(src);
            return;
        }
        String sub = args[0].toLowerCase(Locale.ROOT);
        proxy.getScheduler().buildTask(plugin, () -> {
            try {
                switch (sub) {
                    case "allow" -> handleAllow(src, args);
                    case "revoke" -> handleRevoke(src, args);
                    case "reload" -> {
                        config.load();
                        src.sendMessage(Component.text("[pwt-netopt] 配置已重新加载 (policy=" + config.policy() + ")。", NamedTextColor.GREEN));
                    }
                    case "status" -> handleStatus(src, args);
                    case "flush" -> {
                        aggregator.flushToDatabase();
                        src.sendMessage(Component.text("[pwt-netopt] 内存统计已立即刷盘到 SQLite。", NamedTextColor.GREEN));
                    }
                    case "stats" -> {
                        String server = args.length >= 2 ? args[1] : "all";
                        int hours = args.length >= 3 ? parseHours(args[2], 24) : 24;
                        aggregator.flushToDatabase();
                        List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryModeComparison(server, sinceHour(hours));
                        renderComparison(src, "NETOPT vs VANILLA 对比 [" + server + "] (最近 " + hours + " 小时)", rows);
                    }
                    case "top" -> {
                        String server = args.length >= 2 ? args[1] : "all";
                        int hours = args.length >= 3 ? parseHours(args[2], 24) : 24;
                        aggregator.flushToDatabase();
                        List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryTopPlayers(server, sinceHour(hours), 10);
                        renderComparison(src, "Top 10 耗流玩家 [" + server + "] (最近 " + hours + " 小时)", rows);
                    }
                    case "player" -> {
                        if (args.length < 2) {
                            src.sendMessage(Component.text("用法: /netopt player <玩家名> [小时数]", NamedTextColor.YELLOW));
                            return;
                        }
                        int hours = args.length >= 3 ? parseHours(args[2], 24) : 24;
                        aggregator.flushToDatabase();
                        List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryPlayerStats(args[1], sinceHour(hours));
                        renderComparison(src, "玩家 " + args[1] + " 流量统计 (最近 " + hours + " 小时)", rows);
                    }
                    case "export" -> {
                        int hours = args.length >= 2 ? parseHours(args[1], 24) : 24;
                        aggregator.flushToDatabase();
                        Path csv = storage.exportCsv(exportDir, sinceHour(hours));
                        src.sendMessage(Component.text("[pwt-netopt] 已导出 CSV: " + csv.toAbsolutePath(), NamedTextColor.GREEN));
                    }
                    default -> sendHelp(src);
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

    private void handleStatus(CommandSource src, String[] args) {
        if (args.length >= 2) {
            Optional<Player> opt = proxy.getPlayer(args[1]);
            if (opt.isEmpty()) {
                src.sendMessage(Component.text("[pwt-netopt] 玩家不在线: " + args[1], NamedTextColor.YELLOW));
                return;
            }
            Player p = opt.get();
            NetOptSession s = sessions.get(p.getUniqueId());
            if (s == null) {
                src.sendMessage(Component.text("[pwt-netopt] " + p.getUsername() + ": 无会话记录", NamedTextColor.GRAY));
                return;
            }
            src.sendMessage(Component.text(String.format(
                    "[pwt-netopt] %s | 状态=%s | 模式=%s | 子服=%s | caps=0x%02X",
                    p.getUsername(), s.state(), s.protocolMode(), s.currentServerName(), s.acceptedCaps()
            ), NamedTextColor.AQUA));
            return;
        }
        long netoptCount = sessions.values().stream().filter(s -> s.state() == NetOptSession.State.ACTIVE).count();
        long vanillaCount = sessions.values().stream().filter(s -> s.state() == NetOptSession.State.VANILLA_FALLBACK).count();
        src.sendMessage(Component.text(String.format(
                "=== pwt-netopt 状态 ===\n策略=%s | Zstd可用=%s | 在线会话=%d (NETOPT=%d, VANILLA=%d) | 豁免列表=%d",
                config.policy(), ZstdNativeAvailability.isAvailable(),
                sessions.size(), netoptCount, vanillaCount, config.optionalPlayers().size()
        ), NamedTextColor.GOLD));
    }

    private static void renderComparison(CommandSource src, String title, List<SqliteTrafficStorage.ModeSummaryRow> rows) {
        src.sendMessage(Component.text("=== " + title + " ===", NamedTextColor.GOLD));
        if (rows.isEmpty()) {
            src.sendMessage(Component.text("暂无记录。", NamedTextColor.GRAY));
            return;
        }
        for (SqliteTrafficStorage.ModeSummaryRow r : rows) {
            String rateStr = r.activeSec() > 0
                    ? String.format(" | 人均 %.2f KB/s", (r.s2cWire() / 1024.0) / r.activeSec())
                    : "";
            String frameStr = r.s2cFrames() > 0
                    ? String.format(" | 均 %.1f 包/帧", r.avgPktsPerFrame())
                    : "";
            String line = String.format("• %s [%s] | 下行 %s (原%s, 省%.1f%%) [%d包/%d帧%s]%s | 上行 %s [%d包]",
                    r.label(),
                    r.protocolMode(),
                    formatBytes(r.s2cWire()),
                    formatBytes(r.s2cRaw()),
                    r.s2cSavePct(),
                    r.s2cPackets(),
                    r.s2cFrames(),
                    frameStr,
                    rateStr,
                    formatBytes(r.c2sWire()),
                    r.c2sPackets());
            src.sendMessage(Component.text(line, "NETOPT".equals(r.protocolMode()) ? NamedTextColor.GREEN : NamedTextColor.AQUA));
        }
    }

    private static void sendHelp(CommandSource src) {
        src.sendMessage(Component.text("=== pwt-netopt 指令 ===", NamedTextColor.GOLD));
        src.sendMessage(Component.text("/netopt status [玩家名] - 查看插件与玩家协议状态", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt allow <玩家名|UUID> - 加入豁免名单（允许原版回退）", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt revoke <玩家名|UUID> - 移除豁免名单", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt reload - 重载配置", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt stats [子服|all] [小时数] - 对比 NETOPT 与 VANILLA", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt top [子服|all] [小时数] - Top 10 耗流玩家", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt player <玩家名> [小时数] - 指定玩家统计", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt export [小时数] - 导出 CSV", NamedTextColor.WHITE));
        src.sendMessage(Component.text("/netopt flush - 立即刷盘 SQLite", NamedTextColor.WHITE));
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
        if (kb < 1024) return String.format("%.1f KB", kb);
        double mb = kb / 1024.0;
        if (mb < 1024) return String.format("%.2f MB", mb);
        return String.format("%.2f GB", mb / 1024.0);
    }
}
