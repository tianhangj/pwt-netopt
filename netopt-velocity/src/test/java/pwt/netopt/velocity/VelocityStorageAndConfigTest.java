package pwt.netopt.velocity;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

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
        assertEquals(15, cfg.codecConfig().flushIntervalMs(), "default flush-interval-ms should be 15");
        assertFalse(cfg.allowBatchOnlyFallback(), "allow-batch-only-fallback should default to false");
        assertEquals(20, cfg.codecConfig().windowLog(), "default window-log should be 20 (1 MB)");
        assertEquals(3, cfg.codecConfig().compressionLevel(), "default compression level should be 3");
        assertEquals(3, cfg.codecConfig().fastCompressionLevel(), "fastCompressionLevel should align with compressionLevel");

        // 校验 v2 [cache] 默认参数
        var cache = cfg.codecConfig().sessionCache();
        assertTrue(cache.enabled(), "session cache should be enabled by default");
        assertEquals(2048, cache.maxSlots());
        assertEquals(32 * 1024 * 1024, cache.maxCacheBytes());
        assertEquals(4096, cache.minEntryBytes());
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
        assertEquals(20, readCompleteCfg.codecConfig().flushIntervalMs());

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
            agg.recordS2cCacheHit("survival", "u1", "Steve", "NETOPT", 40_000);
            agg.recordS2cCacheHit("survival", "u1", "Steve", "NETOPT", 20_000);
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

            assertEquals("VANILLA", vanilla.protocolMode());
            assertEquals(1.0, vanilla.avgPktsPerFrame(), 0.01);
            assertEquals(18.0, vanilla.s2cSavePct(), 0.01);
            assertEquals(0, vanilla.s2cCacheHits());
            assertEquals(0, vanilla.s2cCacheHitBytes());

            Path csv = storage.exportCsv(tempDir.resolve("exports"), since);
            assertTrue(Files.exists(csv));
            String csvText = Files.readString(csv);
            assertTrue(csvText.contains("s2c_cache_hits,s2c_cache_hit_bytes,s2c_cache_hit_rate_pct"), csvText);
            assertTrue(csvText.contains("NETOPT"));
            assertTrue(csvText.contains("VANILLA"));
            assertTrue(csvText.contains(",2,60000,60.00%,"), csvText);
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
            agg.recordS2cCacheHit("survival", "legacy-u1", "OldSteve", "NETOPT", 30_000);
            agg.flushToDatabase();

            List<SqliteTrafficStorage.ModeSummaryRow> after = storage.queryModeComparison("survival", hour);
            assertEquals(1, after.size());
            assertEquals(100_000, after.getFirst().s2cRaw());
            assertEquals(20_000, after.getFirst().s2cWire());
            assertEquals(1, after.getFirst().s2cCacheHits());
            assertEquals(30_000, after.getFirst().s2cCacheHitBytes());
            assertEquals(30.0, after.getFirst().s2cCacheHitRatePct(), 0.01);
        }
    }
}
