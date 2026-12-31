package pwt.netopt.velocity;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class VelocityStorageAndConfigTest {

    @Test
    void configLoadsAndPersistsAllowRevoke(@TempDir Path tempDir) throws Exception {
        VelocityPluginConfig cfg = new VelocityPluginConfig(tempDir);
        cfg.load();
        assertEquals(VelocityPluginConfig.Policy.REQUIRED, cfg.policy());
        assertTrue(cfg.optionalPlayers().isEmpty());
        assertFalse(cfg.codecConfig().flushOnChannelFlush(), "flush-on-channel-flush should default to false");
        assertFalse(cfg.backendReadCompleteFlush(), "backend-read-complete-flush should default to false");
        assertFalse(cfg.codecConfig().externalFlushDriven(), "externalFlushDriven should mirror backend-read-complete-flush");
        assertEquals(8, cfg.codecConfig().flushIntervalMs(), "default flush-interval-ms should be 8");
        assertFalse(cfg.allowBatchOnlyFallback(), "allow-batch-only-fallback should default to false");
        assertEquals(20, cfg.codecConfig().windowLog(), "default window-log should be 20 (1 MB)");
        assertEquals(3, cfg.codecConfig().compressionLevel(), "default compression level should be 3");
        assertEquals(3, cfg.codecConfig().fastCompressionLevel(), "fastCompressionLevel should align with compressionLevel");

        // 校验 v3 自适应动态合帧默认参数
        var adaptive = cfg.codecConfig().adaptiveFlush();
        assertTrue(adaptive.enabled(), "adaptive-flush should be enabled by default");
        assertEquals(1, adaptive.minIntervalMs());
        assertEquals(8, adaptive.maxIntervalMs());
        assertEquals(60, adaptive.lowDensityPps());
        assertEquals(400, adaptive.highDensityPps());
        assertEquals(120, adaptive.idleGapMs());

        // 校验 v3 [large-packet] 默认参数
        var large = cfg.codecConfig().largePacket();
        assertTrue(large.enabled(), "large-packet split should be enabled by default");
        assertEquals(8192, large.thresholdBytes());
        assertEquals(20, large.windowLog());
        assertEquals(6, large.compressionLevel());
        assertTrue(large.cdcEnabled());
        assertEquals(512, large.cdcMinChunkBytes());
        assertEquals(2048, large.cdcAvgChunkBytes());
        assertEquals(8192, large.cdcMaxChunkBytes());

        // 校验 v3 [cache] 默认参数（支撑 FastCDC 细粒度分块缓存）
        var cache = cfg.codecConfig().sessionCache();
        assertTrue(cache.enabled(), "session cache should be enabled by default");
        assertEquals(16384, cache.maxSlots());
        assertEquals(32 * 1024 * 1024, cache.maxCacheBytes());
        assertEquals(256, cache.minEntryBytes());
        assertEquals(512 * 1024, cache.maxEntryBytes());

        // 自定义 [cache] 配置与关闭开关
        Path customCacheDir = tempDir.resolve("custom-cache");
        Files.createDirectories(customCacheDir);
        Files.writeString(customCacheDir.resolve("config.toml"), """
                [cache]
                enabled = true
                max-slots = 1024
                max-cache-mb = 16
                min-entry-bytes = 2048
                max-entry-bytes = 262144
                """);
        VelocityPluginConfig customCacheCfg = new VelocityPluginConfig(customCacheDir);
        customCacheCfg.load();
        assertTrue(customCacheCfg.codecConfig().sessionCache().enabled());
        assertEquals(1024, customCacheCfg.codecConfig().sessionCache().maxSlots());
        assertEquals(16 * 1024 * 1024, customCacheCfg.codecConfig().sessionCache().maxCacheBytes());
        assertEquals(2048, customCacheCfg.codecConfig().sessionCache().minEntryBytes());
        assertEquals(262144, customCacheCfg.codecConfig().sessionCache().maxEntryBytes());

        Path disabledCacheDir = tempDir.resolve("disabled-cache");
        Files.createDirectories(disabledCacheDir);
        Files.writeString(disabledCacheDir.resolve("config.toml"), """
                [cache]
                enabled = false
                """);
        VelocityPluginConfig disabledCacheCfg = new VelocityPluginConfig(disabledCacheDir);
        disabledCacheCfg.load();
        assertFalse(disabledCacheCfg.codecConfig().sessionCache().enabled());

        // 显式开启 backend-read-complete-flush = true 时正确读取
        Path readCompleteDir = tempDir.resolve("backend-read-complete-enabled");
        Files.createDirectories(readCompleteDir);
        Files.writeString(readCompleteDir.resolve("config.toml"), """
                [compression]
                backend-read-complete-flush = true
                flush-interval-ms = 20
                """);
        VelocityPluginConfig readCompleteCfg = new VelocityPluginConfig(readCompleteDir);
        readCompleteCfg.load();
        assertTrue(readCompleteCfg.backendReadCompleteFlush(),
                "backend-read-complete-flush should be true when explicitly configured");
        assertTrue(readCompleteCfg.codecConfig().externalFlushDriven(),
                "externalFlushDriven should be true when backend-read-complete-flush=true");
        assertEquals(20, readCompleteCfg.codecConfig().flushIntervalMs());
        assertEquals(20, readCompleteCfg.codecConfig().adaptiveFlush().maxIntervalMs(),
                "adaptive-flush-max-ms should default to configured flush-interval-ms when omitted");

        // 兼容旧配置中残留的 fast-level / adaptive-fast-watermark-bytes，静默忽略且不降级
        Path legacyDir = tempDir.resolve("legacy-compat");
        Files.createDirectories(legacyDir);
        Files.writeString(legacyDir.resolve("config.toml"), """
                [compression]
                window-log = 20
                level = 3
                fast-level = -1
                adaptive-fast-watermark-bytes = 49152
                """);
        VelocityPluginConfig legacyCfg = new VelocityPluginConfig(legacyDir);
        legacyCfg.load();
        assertFalse(legacyCfg.codecConfig().flushOnChannelFlush());
        assertEquals(3, legacyCfg.codecConfig().compressionLevel());
        assertEquals(3, legacyCfg.codecConfig().fastCompressionLevel());
        assertEquals(Integer.MAX_VALUE, legacyCfg.codecConfig().adaptiveFastWatermarkBytes());

        // 校验 window-log 越界裁剪（范围 10..22）
        Path customDir = tempDir.resolve("window-clamp");
        Files.createDirectories(customDir);
        Files.writeString(customDir.resolve("config.toml"), """
                [compression]
                window-log = 24
                level = 3
                """);
        VelocityPluginConfig clampedHigh = new VelocityPluginConfig(customDir);
        clampedHigh.load();
        assertEquals(22, clampedHigh.codecConfig().windowLog());

        // 模拟运行期 reload 变更 window-log 后，已固化 NegotiationSnapshot 仍与协商值一致
        Files.writeString(customDir.resolve("config.toml"), """
                [compression]
                window-log = 16
                level = 1
                """);
        var snapBase = clampedHigh.codecConfig();
        var neg = pwt.netopt.core.protocol.NegotiatePayload.create(
                snapBase.zstdEnabled(), snapBase.windowLog(), snapBase.maxBatchBytes());
        var snapshot = new pwt.netopt.velocity.pipeline.NetOptSession.NegotiationSnapshot(
                snapBase, neg.caps(), neg.windowLog(), neg.maxBatchBytes());
        clampedHigh.load();
        assertEquals(16, clampedHigh.codecConfig().windowLog(), "Reloaded config should reflect new window-log");
        var activeCfg = snapshot.codecConfig().withNegotiated(
                pwt.netopt.core.protocol.NetOptConstants.CAP_ALL,
                snapshot.announcedWindowLog(),
                snapshot.announcedMaxBatchBytes());
        assertEquals(22, activeCfg.windowLog(), "In-flight session must keep negotiated windowLog across reload");

        UUID u = UUID.fromString("12345678-1234-1234-1234-1234567890ab");
        assertTrue(cfg.addOptionalPlayer(u.toString()));
        assertFalse(cfg.addOptionalPlayer(u.toString()));
        assertTrue(cfg.addOptionalPlayer("Alex"));
        assertTrue(cfg.isOptionalPlayer(u, "OtherName"));
        assertTrue(cfg.isOptionalPlayer(UUID.randomUUID(), "alex"));

        // Reload from disk to confirm persistence
        VelocityPluginConfig reloaded = new VelocityPluginConfig(tempDir);
        reloaded.load();
        assertTrue(reloaded.isOptionalPlayer(u, "OtherName"));
        assertTrue(reloaded.isOptionalPlayer(UUID.randomUUID(), "Alex"));

        assertTrue(reloaded.removeOptionalPlayer("alex"));
        assertFalse(reloaded.isOptionalPlayer(UUID.randomUUID(), "Alex"));
    }

    @Test
    void sqliteStorageRecordsAndComparesNetoptVsVanilla(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);

            agg.recordS2c("survival", "u1", "Steve", "NETOPT", 100_000, 35_000, 1200, 20);
            agg.recordS2cCacheEvent("survival", "u1", "Steve", "NETOPT", 40_000, true, false, 0, true);
            agg.recordS2cCacheEvent("survival", "u1", "Steve", "NETOPT", 20_000, true, false, 0, true);
            agg.recordS2cCacheEvent("survival", "u1", "Steve", "NETOPT", 20_000, false, true, 3, true);
            agg.recordC2s("survival", "u1", "Steve", "NETOPT", 2_000, 1_500, 50);
            agg.recordOnlineSeconds("survival", "u1", "Steve", 100);

            agg.recordS2c("survival", "u2", "Alex", "VANILLA", 100_000, 82_000, 1200, 1200);
            agg.recordC2s("survival", "u2", "Alex", "VANILLA", 2_000, 2_000, 50);
            agg.recordOnlineSeconds("survival", "u2", "Alex", 100);

            agg.flushToDatabase();

            long since = TrafficAggregator.currentHourTs();
            List<SqliteTrafficStorage.ModeSummaryRow> rows = storage.queryModeComparison("survival", since);
            assertEquals(2, rows.size());

            SqliteTrafficStorage.ModeSummaryRow netopt = rows.get(0);
            SqliteTrafficStorage.ModeSummaryRow vanilla = rows.get(1);
            assertEquals("NETOPT", netopt.protocolMode());
            assertEquals(60.0, netopt.avgPktsPerFrame(), 0.01);
            assertEquals(65.0, netopt.s2cSavePct(), 0.01);
            assertEquals(2, netopt.s2cCacheHits());
            assertEquals(60_000, netopt.s2cCacheHitBytes());
            assertEquals(60.0, netopt.s2cCacheHitRatePct(), 0.01);
            assertEquals(3, netopt.s2cCacheCandidates());
            assertEquals(80_000, netopt.s2cCacheCandidateBytes());
            assertEquals(3, netopt.s2cCacheEvictions());
            assertEquals(75.0, netopt.s2cCandidateHitRatePct(), 0.01);

            assertEquals("VANILLA", vanilla.protocolMode());
            assertEquals(1.0, vanilla.avgPktsPerFrame(), 0.01);
            assertEquals(18.0, vanilla.s2cSavePct(), 0.01);
            assertEquals(0, vanilla.s2cCacheHits());
            assertEquals(0, vanilla.s2cCacheHitBytes());
            assertEquals(0, vanilla.s2cCacheCandidates());
            assertEquals(0, vanilla.s2cCacheCandidateBytes());
            assertEquals(0, vanilla.s2cCacheEvictions());

            Path csv = storage.exportCsv(tempDir.resolve("exports"), since);
            assertTrue(Files.exists(csv));
            String csvText = Files.readString(csv);
            assertTrue(csvText.contains("s2c_cache_hits,s2c_cache_hit_bytes,s2c_cache_hit_rate_pct,s2c_cache_candidates,s2c_cache_candidate_bytes,s2c_cache_evictions,s2c_candidate_hit_rate_pct"), csvText);
            assertTrue(csvText.contains("NETOPT"));
            assertTrue(csvText.contains("VANILLA"));
            assertTrue(csvText.contains(",2,60000,60.00%,3,80000,3,75.00%,"), csvText);
        }
    }

    @Test
    void p1AntiStallClampsZeroFlushIntervalWhenNoOtherFlushTriggerEnabled(@TempDir Path tempDir) throws Exception {
        Path stallDir = tempDir.resolve("stall-risk");
        Files.createDirectories(stallDir);
        Files.writeString(stallDir.resolve("config.toml"), """
                [compression]
                adaptive-flush = false
                flush-interval-ms = 0
                backend-read-complete-flush = false
                flush-on-channel-flush = false
                """);
        VelocityPluginConfig stallCfg = new VelocityPluginConfig(stallDir);
        stallCfg.load();
        assertFalse(stallCfg.codecConfig().adaptiveFlush().enabled());
        assertFalse(stallCfg.backendReadCompleteFlush());
        assertFalse(stallCfg.codecConfig().flushOnChannelFlush());
        assertEquals(1, stallCfg.codecConfig().flushIntervalMs(),
                "P1 anti-stall must clamp flush-interval-ms=0 to 1ms when adaptive/backend/channel flushes are all disabled");

        // 即使开启 backend-read-complete-flush = true，只要 flush-on-channel-flush = false 且 adaptive-flush = false，
        // 仍必须将 flush-interval-ms = 0 纠正为 1ms（防止 CONFIGURATION 与代理自发包卡死）
        Path extDir = tempDir.resolve("external-driven");
        Files.createDirectories(extDir);
        Files.writeString(extDir.resolve("config.toml"), """
                [compression]
                adaptive-flush = false
                flush-interval-ms = 0
                backend-read-complete-flush = true
                flush-on-channel-flush = false
                """);
        VelocityPluginConfig extCfg = new VelocityPluginConfig(extDir);
        extCfg.load();
        assertEquals(1, extCfg.codecConfig().flushIntervalMs(),
                "backend-read-complete-flush alone cannot allow flush-interval-ms=0");
        assertTrue(extCfg.codecConfig().externalFlushDriven());

        // 仅当 flush-on-channel-flush = true 时才允许显式 flush-interval-ms = 0
        Path explicitFlushDir = tempDir.resolve("explicit-channel-flush");
        Files.createDirectories(explicitFlushDir);
        Files.writeString(explicitFlushDir.resolve("config.toml"), """
                [compression]
                adaptive-flush = false
                flush-interval-ms = 0
                flush-on-channel-flush = true
                """);
        VelocityPluginConfig explicitCfg = new VelocityPluginConfig(explicitFlushDir);
        explicitCfg.load();
        assertEquals(0, explicitCfg.codecConfig().flushIntervalMs());
        assertTrue(explicitCfg.codecConfig().flushOnChannelFlush());
    }

    @Test
    void p2SqliteFlushFailureRetainsPendingDeltaAndRetriesCleanlyOnRecovery(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test-p2-retry");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            TrafficAggregator agg = new TrafficAggregator(storage, logger);

            Field connField = SqliteTrafficStorage.class.getDeclaredField("connection");
            connField.setAccessible(true);
            Connection conn = (Connection) connField.get(storage);

            try (Statement st = conn.createStatement()) {
                // 1. 写入 1000/400 并通过 PRAGMA query_only=ON 模拟 SQLite 写入失败（对应 StatsCheck.java 复现场景）
                agg.recordS2c("local", "p1", "test", "NETOPT", 1000, 400, 20, 5);
                agg.recordS2cCacheEvent("local", "p1", "test", "NETOPT", 600, true, false, 0, true);
                agg.recordS2cCacheEvent("local", "p1", "test", "NETOPT", 400, false, true, 2, true);
                agg.recordOnlineSeconds("local", "p1", "test", 30);

                st.execute("PRAGMA query_only=ON");
                TrafficAggregator.FlushResult failedRes = agg.flushToDatabase();
                assertFalse(failedRes.success(), "FlushResult must report failure on read-only SQLite");
                assertEquals(2, failedRes.pendingRows());
                assertNotNull(failedRes.errorMessage());

                assertEquals(1, agg.failedFlushCount(), "failedFlushCount must increment on SQLite failure");
                assertEquals(2, agg.pendingFlushRowCount(), "both traffic and online deltas must be retained in pending buffer");
                assertTrue(storage.queryModeComparison("all", 0).isEmpty(), "failed transaction must not persist partial rows");

                // 2. 解除只读后立即重试刷盘 -> 完整提交 1000/400，无丢失
                st.execute("PRAGMA query_only=OFF");
                TrafficAggregator.FlushResult retryRes = agg.flushToDatabase();
                assertTrue(retryRes.success(), "FlushResult must report success after recovery");
                assertEquals(2, retryRes.flushedRows());
                assertEquals(0, retryRes.pendingRows());

                assertEquals(1, agg.failedFlushCount());
                assertEquals(0, agg.pendingFlushRowCount(), "pending buffer must clear after successful retry");
                List<SqliteTrafficStorage.ModeSummaryRow> afterRetry = storage.queryModeComparison("all", 0);
                assertEquals(1, afterRetry.size());
                assertEquals(1000, afterRetry.getFirst().s2cRaw());
                assertEquals(400, afterRetry.getFirst().s2cWire());
                assertEquals(30, afterRetry.getFirst().activeSec());

                // 3. 继续新增 100/40 并刷盘 + 额外一次空刷盘 -> SQLite 精确为 1100/440，绝无重复累加
                agg.recordS2c("local", "p1", "test", "NETOPT", 100, 40, 2, 1);
                agg.flushToDatabase();
                agg.flushToDatabase();

                var finalRow = storage.queryModeComparison("all", 0).getFirst();
                assertEquals(1100, finalRow.s2cRaw());
                assertEquals(440, finalRow.s2cWire());
                assertEquals(22, finalRow.s2cPackets());
                assertEquals(6, finalRow.s2cFrames());
                assertEquals(1, finalRow.s2cCacheHits());
                assertEquals(600, finalRow.s2cCacheHitBytes());
                assertEquals(2, finalRow.s2cCacheCandidates());
                assertEquals(1000, finalRow.s2cCacheCandidateBytes());
                assertEquals(2, finalRow.s2cCacheEvictions());
                assertEquals(60.0, finalRow.s2cCandidateHitRatePct(), 0.01);
                assertEquals(1, agg.failedFlushCount());
                assertEquals(0, agg.pendingFlushRowCount());
            }
        }
    }

    @Test
    void sqliteMigratesLegacyV1SchemaSmoothlyAndPreservesHistoricalRows(@TempDir Path tempDir) throws Exception {
        // 1. 预先构造不含 s2c_cache_hits / s2c_cache_hit_bytes 的旧版 v1 SQLite 库并插入历史数据
        Path dbFile = tempDir.resolve("traffic-stats.db");
        long hour = TrafficAggregator.currentHourTs();
        Class.forName("org.sqlite.JDBC");
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbFile.toAbsolutePath());
             Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE hourly_player_traffic (
                    hour_ts       INTEGER NOT NULL,
                    server_name   TEXT    NOT NULL,
                    player_uuid   TEXT    NOT NULL,
                    protocol_mode TEXT    NOT NULL,
                    player_name   TEXT    NOT NULL,
                    s2c_raw       INTEGER NOT NULL DEFAULT 0,
                    s2c_wire      INTEGER NOT NULL DEFAULT 0,
                    s2c_packets   INTEGER NOT NULL DEFAULT 0,
                    s2c_frames    INTEGER NOT NULL DEFAULT 0,
                    c2s_raw       INTEGER NOT NULL DEFAULT 0,
                    c2s_wire      INTEGER NOT NULL DEFAULT 0,
                    c2s_packets   INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (hour_ts, server_name, player_uuid, protocol_mode)
                );
            """);
            st.execute("INSERT INTO hourly_player_traffic VALUES (" + hour
                    + ", 'survival', 'legacy-u1', 'NETOPT', 'OldSteve', 50000, 15000, 400, 10, 1000, 800, 20);");
        }

        // 2. 用新版 SqliteTrafficStorage.init() 打开旧库 -> 应平滑 ALTER TABLE ADD COLUMN 并兼容增量写入
        var logger = LoggerFactory.getLogger("test-migration");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();
            List<SqliteTrafficStorage.ModeSummaryRow> before = storage.queryModeComparison("survival", hour);
            assertEquals(1, before.size());
            assertEquals(50_000, before.getFirst().s2cRaw());
            assertEquals(0, before.getFirst().s2cCacheHits());
            assertEquals(0, before.getFirst().s2cCacheHitBytes());

            TrafficAggregator agg = new TrafficAggregator(storage, logger);
            agg.recordS2c("survival", "legacy-u1", "OldSteve", "NETOPT", 50_000, 5_000, 50, 5);
            agg.recordS2cCacheEvent("survival", "legacy-u1", "OldSteve", "NETOPT", 30_000, true, false, 0, true);
            agg.recordS2cCacheEvent("survival", "legacy-u1", "OldSteve", "NETOPT", 10_000, false, true, 1, true);
            agg.flushToDatabase();

            List<SqliteTrafficStorage.ModeSummaryRow> after = storage.queryModeComparison("survival", hour);
            assertEquals(1, after.size());
            assertEquals(100_000, after.getFirst().s2cRaw());
            assertEquals(20_000, after.getFirst().s2cWire());
            assertEquals(1, after.getFirst().s2cCacheHits());
            assertEquals(30_000, after.getFirst().s2cCacheHitBytes());
            assertEquals(30.0, after.getFirst().s2cCacheHitRatePct(), 0.01);
            assertEquals(2, after.getFirst().s2cCacheCandidates());
            assertEquals(40_000, after.getFirst().s2cCacheCandidateBytes());
            assertEquals(1, after.getFirst().s2cCacheEvictions());
            assertEquals(75.0, after.getFirst().s2cCandidateHitRatePct(), 0.01);
        }
    }

    /**
     * 复现复审报告 RateCheck.java 场景（同小时与跨小时）：
     * 同一玩家以 1 KiB/s 在 NETOPT 游玩 600s、在 VANILLA 游玩 1800s，
     * stats / player / top 三条查询必须分别准确得出 600s 与 1800s（均为 1.00 KiB/s），绝无 66.7% 虚构速率差。
     */
    @Test
    void perProtocolOnlineTimePreventsRateDistortionInSameAndDifferentHours(@TempDir Path tempDir) throws Exception {
        var logger = LoggerFactory.getLogger("test-rate-check");
        for (boolean sameHour : List.of(true, false)) {
            Path subDir = tempDir.resolve("rate-" + sameHour);
            try (SqliteTrafficStorage db = new SqliteTrafficStorage(subDir, logger)) {
                db.init();
                var clock = new java.util.concurrent.atomic.AtomicLong(360000L);
                TrafficAggregator agg = new TrafficAggregator(db, logger, clock::get);
                for (int i = 0; i < 480; i++) {
                    if (i == 120 && !sameHour) {
                        clock.set(363600L);
                    }
                    String mode = i < 120 ? "NETOPT" : "VANILLA";
                    agg.recordS2c("lobby", "p1", "Alice", mode, 10240, 5120, 20, 5);
                    agg.recordOnlineSeconds("lobby", "p1", "Alice", mode, 5L);
                    clock.addAndGet(5);
                }
                assertTrue(agg.flushToDatabase().success());

                for (List<SqliteTrafficStorage.ModeSummaryRow> rows : List.of(
                        db.queryModeComparison("all", 0),
                        db.queryPlayerStats("Alice", 0),
                        db.queryTopPlayers("all", 0, 10)
                )) {
                    assertEquals(2, rows.size());
                    long totalSec = 0;
                    for (var row : rows) {
                        assertTrue(row.rateReliable(), "Per-protocol online time must be reliable");
                        long expectedSec = "NETOPT".equals(row.protocolMode()) ? 600L : 1800L;
                        assertEquals(expectedSec, row.activeSec(), "sameHour=" + sameHour + " mode=" + row.protocolMode());
                        assertEquals(1.0, row.s2cWire() / 1024.0 / row.activeSec(), 0.001,
                                "Both modes must report true 1.00 KiB/s");
                        totalSec += row.activeSec();
                    }
                    assertEquals(2400L, totalSec);
                }
            }
        }
    }

    /**
     * 验证旧版未按 protocol_mode 分开的 hourly_player_online 表迁移：
     * - 仅含单一模式的小时自动准确归属该协议；
     * - 同一小时内含混合模式的历史记录标记为 LEGACY_MIXED，查询返回 rateReliable() == false 以便命令隐藏误导性速率比较。
     */
    @Test
    void legacyOnlineTableMigrationSeparatesSingleModeAndFlagsMixedHistory(@TempDir Path tempDir) throws Exception {
        Path dbFile = tempDir.resolve("traffic-stats.db");
        long hourSingle = 360000L;
        long hourMixed = 363600L;
        Class.forName("org.sqlite.JDBC");
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbFile.toAbsolutePath());
             Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE hourly_player_traffic (
                    hour_ts       INTEGER NOT NULL,
                    server_name   TEXT    NOT NULL,
                    player_uuid   TEXT    NOT NULL,
                    protocol_mode TEXT    NOT NULL,
                    player_name   TEXT    NOT NULL,
                    s2c_raw       INTEGER NOT NULL DEFAULT 0,
                    s2c_wire      INTEGER NOT NULL DEFAULT 0,
                    s2c_packets   INTEGER NOT NULL DEFAULT 0,
                    s2c_frames    INTEGER NOT NULL DEFAULT 0,
                    c2s_raw       INTEGER NOT NULL DEFAULT 0,
                    c2s_wire      INTEGER NOT NULL DEFAULT 0,
                    c2s_packets   INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (hour_ts, server_name, player_uuid, protocol_mode)
                );
            """);
            st.execute("""
                CREATE TABLE hourly_player_online (
                    hour_ts     INTEGER NOT NULL,
                    server_name TEXT    NOT NULL,
                    player_uuid TEXT    NOT NULL,
                    player_name TEXT    NOT NULL,
                    active_sec  INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (hour_ts, server_name, player_uuid)
                );
            """);
            // 单模式历史小时（纯 NETOPT）：应准确归属 NETOPT
            st.execute("INSERT INTO hourly_player_traffic VALUES (" + hourSingle
                    + ", 'lobby', 'u-single', 'NETOPT', 'Bob', 20000, 10240, 50, 5, 0, 0, 0);");
            st.execute("INSERT INTO hourly_player_online VALUES (" + hourSingle
                    + ", 'lobby', 'u-single', 'Bob', 100);");
            // 混合模式历史小时（同小时含 NETOPT 与 VANILLA）：应标为 LEGACY_MIXED，严禁重复归属两边
            st.execute("INSERT INTO hourly_player_traffic VALUES (" + hourMixed
                    + ", 'survival', 'u-mixed', 'NETOPT', 'Alice', 60000, 30720, 100, 10, 0, 0, 0);");
            st.execute("INSERT INTO hourly_player_traffic VALUES (" + hourMixed
                    + ", 'survival', 'u-mixed', 'VANILLA', 'Alice', 60000, 61440, 100, 100, 0, 0, 0);");
            st.execute("INSERT INTO hourly_player_online VALUES (" + hourMixed
                    + ", 'survival', 'u-mixed', 'Alice', 2400);");
        }

        var logger = LoggerFactory.getLogger("test-online-migration");
        try (SqliteTrafficStorage storage = new SqliteTrafficStorage(tempDir, logger)) {
            storage.init();

            // 单模式 lobby 查询：activeSec=100 且 rateReliable=true
            List<SqliteTrafficStorage.ModeSummaryRow> lobbyRows = storage.queryModeComparison("lobby", 0);
            assertEquals(1, lobbyRows.size());
            assertEquals(100L, lobbyRows.getFirst().activeSec());
            assertEquals(0L, lobbyRows.getFirst().unattributedActiveSec());
            assertTrue(lobbyRows.getFirst().rateReliable());

            // 混合模式 survival 查询：activeSec=0, unattributedActiveSec=2400, rateReliable=false（字节统计仍完整保留）
            List<SqliteTrafficStorage.ModeSummaryRow> mixedRows = storage.queryModeComparison("survival", 0);
            assertEquals(2, mixedRows.size());
            for (var row : mixedRows) {
                assertEquals(0L, row.activeSec());
                assertEquals(2400L, row.unattributedActiveSec());
                assertFalse(row.rateReliable(), "Mixed legacy hour must mark rateReliable=false");
            }
        }
    }
}
