package pwt.netopt.velocity;

import com.velocitypowered.api.command.SimpleCommand;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.scheduler.ScheduledTask;
import com.velocitypowered.api.scheduler.Scheduler;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.serializer.plain.PlainTextComponentSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.velocity.command.NetOptCommand;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.pipeline.NetOptSession;
import pwt.netopt.velocity.stats.RollingTrafficWindow;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class RollingTrafficAndCommandTest {

    @Test
    void rollingWindowComputes1m5m1hTotalsAvgPeakAndCompressionAccurately() {
        RollingTrafficWindow w = new RollingTrafficWindow();

        // T=1000: 1 秒突发峰值（100 KB raw -> 25 KB wire, 500 pkts, 10 frames）
        w.recordS2c(1000, 100_000, 25_000, 500, 10);
        w.recordS2cCacheEvent(1000, 60_000, true, false, 0, true);
        w.recordS2cCacheEvent(1000, 20_000, false, true, 4, true);
        w.recordC2s(1000, 2_000, 1_000, 20);

        // T=1010: 平稳流量（20 KB raw -> 5 KB wire, 100 pkts, 5 frames）
        w.recordS2c(1010, 20_000, 5_000, 100, 5);

        // 在 T=1019 查询（总跨度 20 秒，仍在 1m 内）
        var s1m = w.snapshot(RollingTrafficWindow.WINDOW_1M_SECONDS, 1019);
        assertEquals(20, s1m.elapsedSeconds());
        assertEquals(122_000, s1m.totalRaw());
        assertEquals(31_000, s1m.totalWire());
        assertEquals(620, s1m.totalPackets());
        assertEquals(26_000, s1m.peakWireBytesPerSec(), "Peak 1s wire must combine S2C+C2S at T=1000");
        assertEquals(520, s1m.peakPacketsPerSec(), "Peak 1s packets must combine S2C+C2S at T=1000");
        assertEquals(31_000.0 / 20.0, s1m.avgWireBytesPerSec(), 0.01);
        assertEquals(620.0 / 20.0, s1m.avgPacketsPerSec(), 0.01);
        assertEquals(31_000.0 * 100.0 / 122_000.0, s1m.compressionRatioPct(), 0.01);
        assertEquals((1.0 - 31_000.0 / 122_000.0) * 100.0, s1m.savePct(), 0.01);
        assertEquals(40.0, s1m.avgPacketsPerFrame(), 0.01);
        assertEquals(1, s1m.s2cCacheHits());
        assertEquals(60_000, s1m.s2cCacheHitBytes());
        assertEquals(50.0, s1m.s2cCacheHitRatePct(), 0.01);
        assertEquals(2, s1m.s2cCacheCandidates());
        assertEquals(80_000, s1m.s2cCacheCandidateBytes());
        assertEquals(4, s1m.s2cCacheEvictions());
        assertEquals(75.0, s1m.s2cCandidateHitRatePct(), 0.01);

        // 推进到 T=1070（距 T=1000 已 70 秒：超出 1m，但仍在 5m 与 1h 内）
        w.recordS2c(1070, 10_000, 4_000, 40, 2);
        var m1At1070 = w.snapshot(RollingTrafficWindow.WINDOW_1M_SECONDS, 1070);
        var m5At1070 = w.snapshot(RollingTrafficWindow.WINDOW_5M_SECONDS, 1070);
        var h1At1070 = w.snapshot(RollingTrafficWindow.WINDOW_1H_SECONDS, 1070);

        assertEquals(4_000, m1At1070.totalWire(), "1m window must exclude T=1000..1010");
        assertEquals(4_000, m1At1070.peakWireBytesPerSec());
        assertEquals(35_000, m5At1070.totalWire(), "5m window must include T=1000, 1010, 1070");
        assertEquals(26_000, m5At1070.peakWireBytesPerSec());
        assertEquals(35_000, h1At1070.totalWire(), "1h window must include T=1000, 1010, 1070");
        assertEquals(26_000, h1At1070.peakWireBytesPerSec(), "1h 10s-bucket must preserve exact 1s peak");
        assertEquals(520, h1At1070.peakPacketsPerSec());
        assertEquals(2, h1At1070.s2cCacheCandidates());
        assertEquals(80_000, h1At1070.s2cCacheCandidateBytes());
        assertEquals(4, h1At1070.s2cCacheEvictions());
        assertEquals(75.0, h1At1070.s2cCandidateHitRatePct(), 0.01);

        // 推进到 T=1400（距 T=1000 已 400 秒：超出 5m，但仍在 1h 内）
        var m5At1400 = w.snapshot(RollingTrafficWindow.WINDOW_5M_SECONDS, 1400);
        var h1At1400 = w.snapshot(RollingTrafficWindow.WINDOW_1H_SECONDS, 1400);
        assertEquals(0, m5At1400.totalWire());
        assertEquals(35_000, h1At1400.totalWire());
        assertEquals(26_000, h1At1400.peakWireBytesPerSec());

        // 推进到 T=5000（超出 1h，所有窗口均已过期清零）
        var h1Expired = w.snapshot(RollingTrafficWindow.WINDOW_1H_SECONDS, 5000);
        assertEquals(0, h1Expired.totalWire());
        assertEquals(0, h1Expired.peakWireBytesPerSec());
    }

    @Test
    void allPlayersCanViewOwnAndServerStatusWhileAdminCommandsRemainProtected(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        AtomicLong clock = new AtomicLong(TrafficAggregator.currentHourTs() + 100L);
        VelocityPluginConfig cfg = new VelocityPluginConfig(tempDir);
        cfg.load();

        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger, clock::get);

            UUID p1Id = UUID.randomUUID();
            UUID p2Id = UUID.randomUUID();
            List<String> p1Messages = new ArrayList<>();
            List<String> p2Messages = new ArrayList<>();

            Player p1 = fakePlayer(p1Id, "Steve", false, p1Messages);
            Player p2 = fakePlayer(p2Id, "AdminAlex", true, p2Messages);

            Map<UUID, NetOptSession> sessions = new ConcurrentHashMap<>();
            NetOptSession s1 = new NetOptSession(p1);
            s1.setCurrentServerName("survival");
            s1.setAcceptedCaps(NetOptConstants.CAP_ALL);
            s1.forceState(NetOptSession.State.ACTIVE);
            sessions.put(p1Id, s1);

            NetOptSession s2 = new NetOptSession(p2);
            s2.setCurrentServerName("creative");
            s2.forceState(NetOptSession.State.VANILLA_FALLBACK);
            sessions.put(p2Id, s2);

            // 记录两名玩家的流量（含 S2C 会话缓存命中、候选未命中与驱逐）
            agg.recordS2c("survival", p1Id.toString(), "Steve", "NETOPT", 200_000, 50_000, 1000, 25);
            agg.recordS2cCacheEvent("survival", p1Id.toString(), "Steve", "NETOPT", 80_000, true, false, 0, true);
            agg.recordS2cCacheEvent("survival", p1Id.toString(), "Steve", "NETOPT", 20_000, false, true, 2, true);
            agg.recordC2s("survival", p1Id.toString(), "Steve", "NETOPT", 4_000, 2_000, 40);
            agg.recordS2c("creative", p2Id.toString(), "AdminAlex", "VANILLA", 100_000, 80_000, 500, 500);
            clock.addAndGet(9); // 跨度 10s

            ProxyServer proxy = fakeProxy(List.of(p1, p2));
            NetOptCommand cmd = new NetOptCommand(new Object(), proxy, cfg, agg, storage, sessions, tempDir);

            // 1. 普通玩家拥有执行 /netopt 的基础权限，且补全仅展示公共子命令
            assertTrue(cmd.hasPermission(invocation(p1)));
            assertEquals(List.of("status", "me", "server", "help"), cmd.suggest(invocation(p1)));
            assertTrue(cmd.suggest(invocation(p2)).contains("reload"));

            // 2. 普通玩家执行 /netopt status：同时展示自己与服务器整体的 1m/5m/1h 完整指标与 v3 配置摘要
            cmd.execute(invocation(p1, "status"));
            String joined = String.join("\n", p1Messages);
            assertTrue(joined.contains("我的 NetOpt 状态 (Steve)"), joined);
            assertTrue(joined.contains("服务器整体 NetOpt 状态"), joined);
            assertTrue(joined.contains("小包 l3 / 大包 w20 l6"), joined);
            assertTrue(joined.contains("CDC=启用"), joined);
            assertTrue(joined.contains("动态合帧 1-8ms"), joined);
            assertTrue(joined.contains("[1m]"), joined);
            assertTrue(joined.contains("[5m]"), joined);
            assertTrue(joined.contains("[1h]"), joined);
            assertTrue(joined.contains("流量"), joined);
            assertTrue(joined.contains("包数"), joined);
            assertTrue(joined.contains("平均速率"), joined);
            assertTrue(joined.contains("峰值速率"), joined);
            assertTrue(joined.contains("较未压缩原包省"), joined);
            assertTrue(joined.contains("缓存命中"), joined);
            assertTrue(joined.contains("候选命中率 80.0%"), joined);
            assertTrue(joined.contains("占原包 40.0%"), joined);
            assertTrue(joined.contains("驱逐 2"), joined);

            // 3. 普通玩家仅查自己或仅查服务器整体均允许
            p1Messages.clear();
            cmd.execute(invocation(p1, "status", "me"));
            String meOnly = String.join("\n", p1Messages);
            assertTrue(meOnly.contains("我的 NetOpt 状态 (Steve)"));
            assertFalse(meOnly.contains("服务器整体 NetOpt 状态"));

            p1Messages.clear();
            cmd.execute(invocation(p1, "status", "server"));
            String serverOnly = String.join("\n", p1Messages);
            assertFalse(serverOnly.contains("我的 NetOpt 状态"));
            assertTrue(serverOnly.contains("服务器整体 NetOpt 状态"));

            // 4. 普通玩家查询他人或执行管理指令被拒绝
            p1Messages.clear();
            cmd.execute(invocation(p1, "status", "AdminAlex"));
            assertTrue(String.join("\n", p1Messages).contains("仅可查看自己或服务器整体状态"));

            p1Messages.clear();
            cmd.execute(invocation(p1, "reload"));
            assertTrue(String.join("\n", p1Messages).contains("没有权限"));

            // 5. 管理员可查询他人状态、执行 /netopt reload 以及 /netopt stats（含候选命中率、相对 VANILLA 省）
            cmd.execute(invocation(p2, "status", "Steve"));
            assertTrue(String.join("\n", p2Messages).contains("玩家 NetOpt 状态 (Steve)"));

            p2Messages.clear();
            cmd.execute(invocation(p2, "reload"));
            String reloadOut = String.join("\n", p2Messages);
            assertTrue(reloadOut.contains("小包 l3 / 大包 w20 l6 + CDC"), reloadOut);
            assertTrue(reloadOut.contains("动态合帧 1-8ms"), reloadOut);

            p2Messages.clear();
            cmd.execute(invocation(p2, "stats", "all", "24"));
            String statsOut = String.join("\n", p2Messages);
            assertTrue(statsOut.contains("NETOPT vs VANILLA 对比"), statsOut);
            assertTrue(statsOut.contains("较未压缩原包省 75.0%"), statsOut);
            assertTrue(statsOut.contains("相对 VANILLA 省 68.8%"), statsOut);
            assertTrue(statsOut.contains("缓存命中 1次/78.1 KB (候选命中率 80.0%, 占原包 40.0%, 驱逐 2)"), statsOut);

            // 6. SQLite 刷盘失败时 /netopt flush 必须回报失败（而非成功），恢复后再刷回报成功，且 status server 展示告警
            Field connField = SqliteTrafficStorage.class.getDeclaredField("connection");
            connField.setAccessible(true);
            Connection conn = (Connection) connField.get(storage);
            try (Statement st = conn.createStatement()) {
                agg.recordS2c("survival", p1Id.toString(), "Steve", "NETOPT", 500, 200, 5, 1);
                st.execute("PRAGMA query_only=ON");

                p2Messages.clear();
                cmd.execute(invocation(p2, "flush"));
                String flushFailOut = String.join("\n", p2Messages);
                assertTrue(flushFailOut.contains("刷盘到 SQLite 失败"), flushFailOut);
                assertTrue(flushFailOut.contains("已保留 1 条待重传"), flushFailOut);
                assertFalse(flushFailOut.contains("内存统计已立即刷盘到 SQLite"), flushFailOut);

                p2Messages.clear();
                cmd.execute(invocation(p2, "status", "server"));
                String warnOut = String.join("\n", p2Messages);
                assertTrue(warnOut.contains("SQLite 刷盘告警"), warnOut);
                assertTrue(warnOut.contains("历史失败 1 次"), warnOut);
                assertTrue(warnOut.contains("当前待重传 1 条"), warnOut);

                st.execute("PRAGMA query_only=OFF");
                p2Messages.clear();
                cmd.execute(invocation(p2, "flush"));
                String flushOkOut = String.join("\n", p2Messages);
                assertTrue(flushOkOut.contains("内存统计已立即刷盘到 SQLite"), flushOkOut);
                assertTrue(flushOkOut.contains("提交 1 条"), flushOkOut);
            }

            // 7. 存在历史混合在线时长（LEGACY_MIXED）时，/netopt stats 必须隐藏速率比较但保留准确字节与压缩比
            agg.recordOnlineSeconds("survival", p1Id.toString(), "Steve", SqliteTrafficStorage.LEGACY_MIXED_MODE, 600L);
            agg.recordOnlineSeconds("creative", p2Id.toString(), "AdminAlex", SqliteTrafficStorage.LEGACY_MIXED_MODE, 600L);
            assertTrue(agg.flushToDatabase().success());
            p2Messages.clear();
            cmd.execute(invocation(p2, "stats", "all", "24"));
            String mixedStatsOut = String.join("\n", p2Messages);
            assertTrue(mixedStatsOut.contains("速率已隐藏(含历史混合时长)"), mixedStatsOut);
            assertTrue(mixedStatsOut.contains("人均速率对比已隐藏(含历史混合时长)"), mixedStatsOut);
            assertFalse(mixedStatsOut.contains("KB/s ("), mixedStatsOut);
        }
    }

    private static SimpleCommand.Invocation invocation(Player source, String... args) {
        return new SimpleCommand.Invocation() {
            @Override
            public String alias() {
                return "netopt";
            }

            @Override
            public com.velocitypowered.api.command.CommandSource source() {
                return source;
            }

            @Override
            public String[] arguments() {
                return args;
            }
        };
    }

    private static Player fakePlayer(UUID uuid, String name, boolean admin, List<String> inbox) {
        return (Player) Proxy.newProxyInstance(
                Player.class.getClassLoader(),
                new Class[]{Player.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getUniqueId" -> uuid;
                    case "getUsername" -> name;
                    case "hasPermission" -> admin;
                    case "sendMessage" -> {
                        if (args != null && args.length > 0 && args[0] instanceof Component c) {
                            inbox.add(PlainTextComponentSerializer.plainText().serialize(c));
                        }
                        yield null;
                    }
                    default -> null;
                }
        );
    }

    private static ProxyServer fakeProxy(List<Player> players) {
        Scheduler inlineScheduler = (Scheduler) Proxy.newProxyInstance(
                Scheduler.class.getClassLoader(),
                new Class[]{Scheduler.class},
                (proxy, method, args) -> {
                    if ("buildTask".equals(method.getName()) && args != null && args.length >= 2 && args[1] instanceof Runnable task) {
                        return Proxy.newProxyInstance(
                                Scheduler.TaskBuilder.class.getClassLoader(),
                                new Class[]{Scheduler.TaskBuilder.class},
                                (tb, tbMethod, tbArgs) -> {
                                    if ("schedule".equals(tbMethod.getName())) {
                                        task.run();
                                        return (ScheduledTask) Proxy.newProxyInstance(
                                                ScheduledTask.class.getClassLoader(),
                                                new Class[]{ScheduledTask.class},
                                                (st, stMethod, stArgs) -> null
                                        );
                                    }
                                    return tb;
                                }
                        );
                    }
                    return null;
                }
        );
        return (ProxyServer) Proxy.newProxyInstance(
                ProxyServer.class.getClassLoader(),
                new Class[]{ProxyServer.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getAllPlayers" -> players;
                    case "getPlayer" -> {
                        String target = (String) args[0];
                        yield players.stream()
                                .filter(p -> p.getUsername().equalsIgnoreCase(target))
                                .findFirst();
                    }
                    case "getScheduler" -> inlineScheduler;
                    default -> Optional.empty();
                }
        );
    }
}
