package pwt.netopt.fabric;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pwt.netopt.fabric.config.NetOptFabricConfig;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class NetOptFabricConfigTest {

    @Test
    void defaultConfigUsesFlushConsolidationDisabledBroadcastCacheAndV3Defaults(@TempDir Path tempDir) throws Exception {
        NetOptFabricConfig cfg = new NetOptFabricConfig(tempDir);
        cfg.load();

        assertEquals(NetOptFabricConfig.ServerMode.BEHIND_VELOCITY, cfg.serverMode());
        assertTrue(cfg.disableBackendCompression());
        assertEquals(NetOptFabricConfig.SendMode.FLUSH_CONSOLIDATION, cfg.sendMode());
        assertFalse(cfg.asyncSendEnabled());
        assertEquals(256, cfg.flushConsolidationThreshold());

        // P1 默认关闭广播缓存，按需开启
        assertFalse(cfg.broadcastCacheEnabled());
        assertEquals(2048, cfg.broadcastCacheMaxEntries());
        assertEquals(16 * 1024 * 1024, cfg.broadcastCacheMaxBytes());

        // [compression] v3 默认值
        assertEquals(20, cfg.codecConfig().windowLog());
        assertEquals(3, cfg.codecConfig().compressionLevel());
        assertEquals(8, cfg.codecConfig().flushIntervalMs());
        assertTrue(cfg.codecConfig().adaptiveFlush().enabled());
        assertEquals(1, cfg.codecConfig().adaptiveFlush().minIntervalMs());
        assertEquals(8, cfg.codecConfig().adaptiveFlush().maxIntervalMs());
        assertEquals(60, cfg.codecConfig().adaptiveFlush().lowDensityPps());
        assertEquals(400, cfg.codecConfig().adaptiveFlush().highDensityPps());
        assertEquals(120, cfg.codecConfig().adaptiveFlush().idleGapMs());

        // [large-packet] v3 默认值
        assertTrue(cfg.largeSplitEnabled());
        assertTrue(cfg.cdcCacheEnabled());
        assertTrue(cfg.codecConfig().largePacket().enabled());
        assertEquals(8192, cfg.codecConfig().largePacket().thresholdBytes());
        assertEquals(20, cfg.codecConfig().largePacket().windowLog());
        assertEquals(6, cfg.codecConfig().largePacket().compressionLevel());
        assertTrue(cfg.codecConfig().largePacket().cdcEnabled());
        assertEquals(512, cfg.codecConfig().largePacket().cdcMinChunkBytes());
        assertEquals(2048, cfg.codecConfig().largePacket().cdcAvgChunkBytes());
        assertEquals(8192, cfg.codecConfig().largePacket().cdcMaxChunkBytes());

        // [cache] v3 默认值
        assertTrue(cfg.cacheEnabled());
        assertEquals(16384, cfg.cacheMaxSlots());
        assertEquals(32 * 1024 * 1024, cfg.cacheMaxBytes());
        assertEquals(32, cfg.cacheMaxMb());
        assertTrue(cfg.codecConfig().sessionCache().enabled());
        assertEquals(16384, cfg.codecConfig().sessionCache().maxSlots());
        assertEquals(32 * 1024 * 1024, cfg.codecConfig().sessionCache().maxCacheBytes());
        assertEquals(256, cfg.codecConfig().sessionCache().minEntryBytes());
        assertEquals(524288, cfg.codecConfig().sessionCache().maxEntryBytes());

        // 确认默认生成的 TOML 模板包含新参数与新默认值
        String tomlText = Files.readString(tempDir.resolve("pwt-netopt.toml"));
        assertTrue(tomlText.contains("send-mode = \"FLUSH_CONSOLIDATION\""));
        assertTrue(tomlText.contains("flush-consolidation-threshold = 256"));
        assertTrue(tomlText.contains("broadcast-cache-enabled = false"));
        assertTrue(tomlText.contains("broadcast-cache-max-entries = 2048"));
        assertTrue(tomlText.contains("broadcast-cache-max-bytes = 16777216"));
        assertTrue(tomlText.contains("window-log = 20"));
        assertTrue(tomlText.contains("level = 3"));
        assertTrue(tomlText.contains("flush-interval-ms = 8"));
        assertTrue(tomlText.contains("adaptive-flush = true"));
        assertTrue(tomlText.contains("[large-packet]"));
        assertTrue(tomlText.contains("threshold-bytes = 8192"));
        assertTrue(tomlText.contains("cdc-enabled = true"));
        assertTrue(tomlText.contains("[cache]"));
        assertTrue(tomlText.contains("max-slots = 16384"));
        assertTrue(tomlText.contains("max-cache-mb = 32"));
        assertTrue(tomlText.contains("min-entry-bytes = 256"));
        assertTrue(tomlText.contains("max-entry-bytes = 524288"));
    }

    @Test
    void customSendModesClampingAndStallPreventionFloorWork(@TempDir Path tempDir) throws Exception {
        Path asyncDir = tempDir.resolve("async");
        Files.createDirectories(asyncDir);
        Files.writeString(asyncDir.resolve("pwt-netopt.toml"), """
                [server]
                send-mode = "ASYNC_QUEUE"
                flush-consolidation-threshold = 128
                broadcast-cache-enabled = true
                broadcast-cache-max-entries = 512
                broadcast-cache-max-bytes = 2097152

                [compression]
                window-log = 25
                level = 3
                flush-interval-ms = 0
                adaptive-flush = false

                [large-packet]
                enabled = true
                threshold-bytes = 16384
                window-log = 21
                level = 7
                cdc-enabled = false

                [cache]
                enabled = true
                max-slots = 1024
                max-cache-mb = 16
                min-entry-bytes = 512
                max-entry-bytes = 131072
                """);
        NetOptFabricConfig asyncCfg = new NetOptFabricConfig(asyncDir);
        asyncCfg.load();
        assertEquals(NetOptFabricConfig.SendMode.ASYNC_QUEUE, asyncCfg.sendMode());
        assertTrue(asyncCfg.asyncSendEnabled());
        assertEquals(128, asyncCfg.flushConsolidationThreshold());
        assertTrue(asyncCfg.broadcastCacheEnabled());
        assertEquals(512, asyncCfg.broadcastCacheMaxEntries());
        assertEquals(2097152, asyncCfg.broadcastCacheMaxBytes());
        assertEquals(22, asyncCfg.codecConfig().windowLog(), "window-log must clamp at max 22");
        // P1 stall-prevention floor: !adaptiveFlush && flushIntervalMs <= 0 -> 1 ms
        assertFalse(asyncCfg.codecConfig().adaptiveFlush().enabled());
        assertEquals(1, asyncCfg.codecConfig().flushIntervalMs(),
                "Stall prevention floor must clamp flush-interval-ms to >= 1 when adaptive-flush=false");
        assertTrue(asyncCfg.largeSplitEnabled());
        assertFalse(asyncCfg.cdcCacheEnabled());
        assertTrue(asyncCfg.codecConfig().largePacket().enabled());
        assertEquals(16384, asyncCfg.codecConfig().largePacket().thresholdBytes());
        assertEquals(21, asyncCfg.codecConfig().largePacket().windowLog());
        assertEquals(7, asyncCfg.codecConfig().largePacket().compressionLevel());
        assertFalse(asyncCfg.codecConfig().largePacket().cdcEnabled());
        assertTrue(asyncCfg.cacheEnabled());
        assertEquals(1024, asyncCfg.cacheMaxSlots());
        assertEquals(16 * 1024 * 1024, asyncCfg.cacheMaxBytes());
        assertEquals(512, asyncCfg.codecConfig().sessionCache().minEntryBytes());
        assertEquals(131072, asyncCfg.codecConfig().sessionCache().maxEntryBytes());

        Path vanillaDir = tempDir.resolve("vanilla");
        Files.createDirectories(vanillaDir);
        Files.writeString(vanillaDir.resolve("pwt-netopt.toml"), """
                [server]
                send-mode = "VANILLA"

                [compression]
                window-log = 8

                [large-packet]
                enabled = false

                [cache]
                enabled = false
                """);
        NetOptFabricConfig vanillaCfg = new NetOptFabricConfig(vanillaDir);
        vanillaCfg.load();
        assertEquals(NetOptFabricConfig.SendMode.VANILLA, vanillaCfg.sendMode());
        assertFalse(vanillaCfg.asyncSendEnabled());
        assertEquals(10, vanillaCfg.codecConfig().windowLog(), "window-log must clamp at min 10");
        assertFalse(vanillaCfg.largeSplitEnabled());
        assertFalse(vanillaCfg.cdcCacheEnabled());
        assertFalse(vanillaCfg.codecConfig().largePacket().enabled());
        assertFalse(vanillaCfg.cacheEnabled());
        assertFalse(vanillaCfg.codecConfig().sessionCache().enabled());
    }
}
