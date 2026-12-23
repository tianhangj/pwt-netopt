package pwt.netopt.core;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.codec.TrafficObserver;
import pwt.netopt.core.protocol.NetOptSignal;

import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 离线回放模拟生产流量结构：
 * ~78% <32B 实体小包 + ~20% 32-128B 状态包 + ~2% 较大区块/元数据载荷。
 */
class OfflineTrafficReplayTest {

    @Test
    void replaySyntheticMinecraftStreamShowsHighCompressionAndZeroLeak() {
        NetOptCodecConfig cfg = NetOptCodecConfig.defaultS2c(true, true);
        AtomicLong totalRaw = new AtomicLong();
        AtomicLong totalWire = new AtomicLong();
        AtomicLong totalPackets = new AtomicLong();
        AtomicLong totalFrames = new AtomicLong();

        TrafficObserver observer = new TrafficObserver() {
            @Override
            public void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int frameCount) {
                totalRaw.addAndGet(rawBytes);
                totalWire.addAndGet(wireBytes);
                totalPackets.addAndGet(packetCount);
                totalFrames.addAndGet(frameCount);
            }
        };

        EmbeddedChannel enc = new EmbeddedChannel(new NetOptBatchZstdEncoder(cfg, observer));
        EmbeddedChannel dec = new EmbeddedChannel(new NetOptFrameDecoder(cfg, false));
        Random rng = new Random(20261223L);
        long decodedCount = 0;

        try {
            // 模拟 100 个 Tick，每 Tick 100 个 S2C 包（合计 10,000 包）
            for (int tick = 0; tick < 100; tick++) {
                for (int i = 0; i < 100; i++) {
                    int roll = rng.nextInt(100);
                    byte[] pkt;
                    if (roll < 78) {
                        // <32B 实体速度/移动包
                        pkt = new byte[12 + rng.nextInt(12)];
                        pkt[0] = (byte) (roll < 40 ? 0x5E : 0x2E);
                        pkt[1] = (byte) (100 + rng.nextInt(16));
                        for (int b = 2; b < pkt.length; b++) pkt[b] = (byte) ((tick + b) & 0x1F);
                    } else if (roll < 98) {
                        // 32-128B 计分板/团队/玩家列表包
                        pkt = new byte[48 + rng.nextInt(64)];
                        pkt[0] = 0x62;
                        for (int b = 1; b < pkt.length; b++) pkt[b] = (byte) ('a' + (b % 10));
                    } else {
                        // 区块片段
                        pkt = new byte[4096];
                        for (int b = 0; b < pkt.length; b++) pkt[b] = (byte) ((b / 16) % 7);
                    }
                    enc.writeOneOutbound(Unpooled.wrappedBuffer(pkt));
                }
                enc.writeOutbound(NetOptSignal.FLUSH_NOW);

                ByteBuf wire;
                while ((wire = enc.readOutbound()) != null) {
                    dec.writeInbound(wire);
                }
                ByteBuf out;
                while ((out = dec.readInbound()) != null) {
                    decodedCount++;
                    out.release();
                }
            }

            assertEquals(10_000, decodedCount);
            assertEquals(10_000, totalPackets.get());
            assertTrue(totalFrames.get() < 500, "Expected strong batching (<500 frames), got " + totalFrames.get());
            double ratio = (double) totalWire.get() / totalRaw.get();
            assertTrue(ratio < 0.25, "Expected wire/raw < 0.25 on realistic MC traffic, got " + ratio);
            System.out.printf("[OfflineReplay] packets=%d frames=%d avgPktsPerFrame=%.1f raw=%dB wire=%dB ratio=%.2f%%%n",
                    totalPackets.get(), totalFrames.get(),
                    (double) totalPackets.get() / totalFrames.get(),
                    totalRaw.get(), totalWire.get(), ratio * 100.0);
        } finally {
            enc.finishAndReleaseAll();
            dec.finishAndReleaseAll();
        }
    }
}
