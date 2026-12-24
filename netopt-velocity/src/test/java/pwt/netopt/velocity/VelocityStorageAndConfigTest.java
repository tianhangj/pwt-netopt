package pwt.netopt.velocity;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import pwt.netopt.velocity.config.VelocityPluginConfig;
import pwt.netopt.velocity.stats.SqliteTrafficStorage;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.nio.file.Files;
import java.nio.file.Path;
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

            assertEquals("VANILLA", vanilla.protocolMode());
            assertEquals(1.0, vanilla.avgPktsPerFrame(), 0.01);
            assertEquals(18.0, vanilla.s2cSavePct(), 0.01);

            Path csv = storage.exportCsv(tempDir.resolve("exports"), since);
            assertTrue(Files.exists(csv));
            String csvText = Files.readString(csv);
            assertTrue(csvText.contains("NETOPT"));
            assertTrue(csvText.contains("VANILLA"));
        }
    }
}
