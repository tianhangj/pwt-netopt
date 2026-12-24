package pwt.netopt.fabric;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pwt.netopt.fabric.config.NetOptFabricConfig;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class NetOptFabricConfigTest {

    @Test
    void defaultConfigUsesFlushConsolidationBroadcastCacheAndTunedZstd(@TempDir Path tempDir) throws Exception {
        NetOptFabricConfig cfg = new NetOptFabricConfig(tempDir);
        cfg.load();

        assertEquals(NetOptFabricConfig.ServerMode.BEHIND_VELOCITY, cfg.serverMode());
        assertTrue(cfg.disableBackendCompression());
        assertEquals(NetOptFabricConfig.SendMode.FLUSH_CONSOLIDATION, cfg.sendMode());
        assertFalse(cfg.asyncSendEnabled());
        assertEquals(256, cfg.flushConsolidationThreshold());

        assertTrue(cfg.broadcastCacheEnabled());
        assertEquals(2048, cfg.broadcastCacheMaxEntries());
        assertEquals(16 * 1024 * 1024, cfg.broadcastCacheMaxBytes());

        assertEquals(20, cfg.codecConfig().windowLog());
        assertEquals(3, cfg.codecConfig().compressionLevel());

        // 确认默认生成的 TOML 模板包含新参数与新默认值
        String tomlText = Files.readString(tempDir.resolve("pwt-netopt.toml"));
        assertTrue(tomlText.contains("send-mode = \"FLUSH_CONSOLIDATION\""));
        assertTrue(tomlText.contains("flush-consolidation-threshold = 256"));
        assertTrue(tomlText.contains("broadcast-cache-enabled = true"));
        assertTrue(tomlText.contains("broadcast-cache-max-entries = 2048"));
        assertTrue(tomlText.contains("broadcast-cache-max-bytes = 16777216"));
        assertTrue(tomlText.contains("window-log = 20"));
        assertTrue(tomlText.contains("level = 3"));
    }

    @Test
    void customSendModesAndWindowLogClampingWork(@TempDir Path tempDir) throws Exception {
        Path asyncDir = tempDir.resolve("async");
        Files.createDirectories(asyncDir);
        Files.writeString(asyncDir.resolve("pwt-netopt.toml"), """
                [server]
                send-mode = "ASYNC_QUEUE"
                flush-consolidation-threshold = 128
                broadcast-cache-enabled = false
                broadcast-cache-max-entries = 512
                broadcast-cache-max-bytes = 2097152

                [compression]
                window-log = 25
                level = 3
                """);
        NetOptFabricConfig asyncCfg = new NetOptFabricConfig(asyncDir);
        asyncCfg.load();
        assertEquals(NetOptFabricConfig.SendMode.ASYNC_QUEUE, asyncCfg.sendMode());
        assertTrue(asyncCfg.asyncSendEnabled());
        assertEquals(128, asyncCfg.flushConsolidationThreshold());
        assertFalse(asyncCfg.broadcastCacheEnabled());
        assertEquals(512, asyncCfg.broadcastCacheMaxEntries());
        assertEquals(2097152, asyncCfg.broadcastCacheMaxBytes());
        assertEquals(22, asyncCfg.codecConfig().windowLog(), "window-log must clamp at max 22");

        Path vanillaDir = tempDir.resolve("vanilla");
        Files.createDirectories(vanillaDir);
        Files.writeString(vanillaDir.resolve("pwt-netopt.toml"), """
                [server]
                send-mode = "VANILLA"

                [compression]
                window-log = 8
                """);
        NetOptFabricConfig vanillaCfg = new NetOptFabricConfig(vanillaDir);
        vanillaCfg.load();
        assertEquals(NetOptFabricConfig.SendMode.VANILLA, vanillaCfg.sendMode());
        assertFalse(vanillaCfg.asyncSendEnabled());
        assertEquals(10, vanillaCfg.codecConfig().windowLog(), "window-log must clamp at min 10");
    }
}
