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
