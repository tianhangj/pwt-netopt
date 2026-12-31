package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.codec.AdaptiveFlushController;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.NetOptSignal;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 使用虚拟时钟验证密度自适应动态微批 Flush 控制器与 P1 防卡死兜底逻辑。
 */
class AdaptiveFlushControllerTest {

    @Test
    void sparsePacketsUseMinIntervalAndDenseBurstsExpandToMaxInterval() {
        AtomicLong virtualClockNs = new AtomicLong(1_000_000_000L);
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true)
                .withAdaptiveFlush(NetOptCodecConfig.AdaptiveFlushConfig.DEFAULT); // min=1ms, max=8ms, low=60pps, high=400pps

        AdaptiveFlushController controller = new AdaptiveFlushController(cfg, virtualClockNs::get);

        // 1. 稀疏单包（间隔 50ms => 20 pkt/s <= 60 pkt/s）应保持 minIntervalMs = 1 ms
        controller.onPacketArrived();
        assertEquals(1, controller.nextFlushDelayMs());
        virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(50));
        controller.onPacketArrived();
        assertEquals(1, controller.nextFlushDelayMs());

        // 2. 中等突发（在 100ms 内共到达 23 个包 => ~230 pkt/s）应平滑插值在 (1, 8) 之间
        virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(250)); // 清空旧桶
        for (int i = 0; i < 23; i++) {
            virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(3));
            controller.onPacketArrived();
        }
        int midDelay = controller.nextFlushDelayMs();
        assertTrue(midDelay > 1 && midDelay < 8,
                "Medium burst (~230 pps) should interpolate between 1ms and 8ms, got " + midDelay);

        // 3. 高频突发（在 50ms 内涌入 50 个包 => >= 500 pkt/s >= 400 pkt/s）应扩张到 maxIntervalMs = 8 ms
        for (int i = 0; i < 50; i++) {
            virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
            controller.onPacketArrived();
        }
        assertEquals(8, controller.nextFlushDelayMs(), "High density burst must expand to maxIntervalMs=8");

        // 4. 正常 50ms MC Tick 间隙（< idleGapMs=120ms）下，高频突发不应被误判为空闲而回落到 minIntervalMs = 1 ms
        virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(50));
        controller.onPacketArrived();
        assertTrue(controller.currentEstimatedPps() > 60.0,
                "100ms sliding bucket should still hold recent burst rate (>60 pps), got " + controller.currentEstimatedPps());
        int tickGapDelay = controller.nextFlushDelayMs();
        assertTrue(tickGapDelay > 1,
                "Normal 50ms MC tick gap (< idleGapMs=120ms) must not prematurely snap high-density traffic back to 1ms, got " + tickGapDelay);

        // 5. 真正跨越 2+ Tick 的空闲停顿（130ms >= idleGapMs=120ms）：首个到达包必须立即回落到 minIntervalMs = 1 ms
        virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(130));
        controller.onPacketArrived();
        assertEquals(1, controller.nextFlushDelayMs(),
                "Idle gap >= idleGapMs (130ms >= 120ms) must immediately snap back to minIntervalMs=1");

        // 5. 长时间空闲 250ms 后再次收到稀疏单包 -> 保持 minIntervalMs = 1 ms
        virtualClockNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
        controller.onPacketArrived();
        assertEquals(1, controller.nextFlushDelayMs(), "Long idle recovery must remain at minIntervalMs=1");
    }

    @Test
    void encoderSchedulesAdaptiveTimerOnEmbeddedChannelVirtualClock() {
        AtomicLong fakeClockNs = new AtomicLong(10_000_000_000L);
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true)
                .withAdaptiveFlush(NetOptCodecConfig.AdaptiveFlushConfig.DEFAULT);

        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(cfg, null, fakeClockNs::get);
        EmbeddedChannel enc = new EmbeddedChannel(encoder);
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        enc.freezeTime();

        try {
            // 稀疏单包：1ms 定时器立即刷出
            byte[] sparsePkt = "sparse-ping-like".getBytes(StandardCharsets.UTF_8);
            enc.writeOneOutbound(Unpooled.wrappedBuffer(sparsePkt));
            assertEquals(1, encoder.currentFlushIntervalMs());
            assertNull(enc.readOutbound(), "Should wait for 1ms timer before advancing clock");

            enc.advanceTimeBy(1, TimeUnit.MILLISECONDS);
            enc.runScheduledPendingTasks();
            ByteBuf sparseFrame = enc.readOutbound();
            assertNotNull(sparseFrame, "Sparse packet must flush at minIntervalMs=1ms");
            dec.writeInbound(sparseFrame);
            ByteBuf decodedSparse = dec.readInbound();
            assertNotNull(decodedSparse);
            decodedSparse.release();

            // 高频突发 50 个小包（100us 间隔 => 高于 400 pps）：扩张到 8ms
            for (int i = 0; i < 50; i++) {
                fakeClockNs.addAndGet(TimeUnit.MICROSECONDS.toNanos(100));
                enc.writeOneOutbound(Unpooled.wrappedBuffer(("b" + i).getBytes(StandardCharsets.UTF_8)));
            }
            assertEquals(8, encoder.currentFlushIntervalMs());

            // 推进 4ms 后不应过早刷出（定时器在 8ms 触发；首个突发包到达时为低密度 1ms 会先刷出，随后新批次按 8ms 聚合）
            enc.advanceTimeBy(2, TimeUnit.MILLISECONDS);
            enc.runScheduledPendingTasks();
            ByteBuf firstBurstFrame = enc.readOutbound();
            if (firstBurstFrame != null) {
                dec.writeInbound(firstBurstFrame);
            }
            // 再写入一批高频包（此时速率已 >= 400 pps，新定时器按 8ms 调度）
            for (int i = 0; i < 10; i++) {
                fakeClockNs.addAndGet(TimeUnit.MICROSECONDS.toNanos(100));
                enc.writeOneOutbound(Unpooled.wrappedBuffer(("d" + i).getBytes(StandardCharsets.UTF_8)));
            }
            enc.advanceTimeBy(4, TimeUnit.MILLISECONDS);
            enc.runScheduledPendingTasks();
            assertNull(enc.readOutbound(), "Dense burst batch scheduled at 8ms must not flush at 4ms");

            enc.advanceTimeBy(4, TimeUnit.MILLISECONDS);
            enc.runScheduledPendingTasks();
            ByteBuf denseFrame = enc.readOutbound();
            assertNotNull(denseFrame, "Dense burst batch must flush at 8ms");
            dec.writeInbound(denseFrame);

            int decodedCount = 0;
            ByteBuf pkt;
            while ((pkt = dec.readInbound()) != null) {
                decodedCount++;
                pkt.release();
            }
            assertEquals(60, decodedCount);
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }

    @Test
    void zeroFlushIntervalWithoutExternalHooksNeverStallsAndEnforces1msFloor() {
        // flushIntervalMs = 0, flushOnChannelFlush = false, externalFlushDriven = false, adaptiveFlush = DISABLED
        NetOptCodecConfig zeroNoExternal = new NetOptCodecConfig(
                true, true, 20, 3, 3, 48, 256, 16384, 65536,
                0, // flushIntervalMs = 0
                Integer.MAX_VALUE,
                NetOptConstants.DEFAULT_MAX_FRAME_BYTES,
                NetOptConstants.DEFAULT_MAX_DECOMPRESSED_BYTES,
                false,
                NetOptCodecConfig.SessionCacheConfig.DISABLED,
                NetOptCodecConfig.LargePacketConfig.DISABLED,
                NetOptCodecConfig.AdaptiveFlushConfig.DISABLED,
                false
        );

        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(zeroNoExternal);
        EmbeddedChannel enc = new EmbeddedChannel(encoder);
        enc.freezeTime();
        try {
            assertEquals(1, encoder.currentFlushIntervalMs(),
                    "flushIntervalMs=0 without flushOnChannelFlush or externalFlushDriven must enforce 1ms floor");
            enc.writeOneOutbound(Unpooled.wrappedBuffer("never-stall".getBytes(StandardCharsets.UTF_8)));
            assertNull(enc.readOutbound());

            enc.advanceTimeBy(1, TimeUnit.MILLISECONDS);
            enc.runScheduledPendingTasks();
            ByteBuf frame = enc.readOutbound();
            assertNotNull(frame, "Packet must flush via 1ms safety timer and never stall");
            frame.release();
        } finally {
            enc.finishAndReleaseAll();
        }

        // 即使 externalFlushDriven = true，只要 flushOnChannelFlush = false 且 flushIntervalMs = 0，
        // 仍必须保留 1ms 安全兜底（后端 readComplete 无法覆盖 CONFIGURATION 或代理自发控制帧）
        NetOptCodecConfig zeroExternalDriven = zeroNoExternal.withExternalFlushDriven(true);
        AdaptiveFlushController externalCtrl = new AdaptiveFlushController(zeroExternalDriven);
        assertEquals(1, externalCtrl.nextFlushDelayMs());

        // 仅当 flushOnChannelFlush = true 且 flushIntervalMs = 0 时才免去内部定时器
        NetOptCodecConfig zeroChannelFlush = zeroNoExternal.withFlushOnChannelFlush(true);
        AdaptiveFlushController chFlushCtrl = new AdaptiveFlushController(zeroChannelFlush);
        assertEquals(0, chFlushCtrl.nextFlushDelayMs());

        // CONFIGURATION 阶段 immediateFlushMode = true 时，即使 flushOnChannelFlush = false 也必须在 channel.flush() 立即刷出控制帧
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        NetOptBatchZstdEncoder configPhaseEncoder = new NetOptBatchZstdEncoder(cfg);
        configPhaseEncoder.setImmediateFlushMode(true);
        EmbeddedChannel cfgCh = new EmbeddedChannel(configPhaseEncoder);
        cfgCh.freezeTime();
        try {
            cfgCh.writeOutbound(Unpooled.wrappedBuffer(new byte[]{0x03})); // FinishConfiguration
            ByteBuf out = cfgCh.readOutbound();
            assertNotNull(out, "immediateFlushMode=true must flush control frames immediately on channel.flush()");
            out.release();

            // 切入 PLAY 关闭 immediateFlushMode 后恢复微批聚合
            configPhaseEncoder.setImmediateFlushMode(false);
            cfgCh.writeOutbound(Unpooled.wrappedBuffer(new byte[]{0x01, 0x02}));
            assertNull(cfgCh.readOutbound(), "After disabling immediateFlushMode, micro-batching resumes");
            cfgCh.writeOutbound(NetOptSignal.FLUSH_NOW);
            ByteBuf flushedLater = cfgCh.readOutbound();
            assertNotNull(flushedLater);
            flushedLater.release();
        } finally {
            cfgCh.finishAndReleaseAll();
        }
    }
}
