package pwt.netopt.velocity.pipeline;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.protocol.NetOptConstants;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class VelocityChannelAccessorTest {

    /**
     * 模拟 Velocity 3.4 / 3.5 上游 PingIdentifyPacket 结构：仅提供无参构造器与 private int id 字段。
     */
    public static final class Velocity35PingIdentifyPacket {
        private int id;

        public Velocity35PingIdentifyPacket() {
        }
    }

    /**
     * 模拟带参构造器 + getId() 变体。
     */
    public static final class LegacyPingPacket {
        private final int id;

        public LegacyPingPacket(int id) {
            this.id = id;
        }

        public int getId() {
            return id;
        }
    }

    /**
     * 模拟 Velocity 内部 PluginMessagePacket（带 getChannel() 方法）。
     */
    public static final class FakePluginMessagePacket {
        private final String channel;

        public FakePluginMessagePacket(String channel) {
            this.channel = channel;
        }

        public String getChannel() {
            return channel;
        }
    }

    /**
     * 模拟仅有私有 channel 字段的 PluginMessagePacket 变体。
     */
    public static final class FieldOnlyPluginMessagePacket {
        private final String channel;

        public FieldOnlyPluginMessagePacket(String channel) {
            this.channel = channel;
        }
    }

    @Test
    void supportsVelocity35NoArgCtorAndPrivateIdField() {
        VelocityChannelAccessor accessor = new VelocityChannelAccessor(LoggerFactory.getLogger("test"));
        assertTrue(accessor.bindPingPacketClass(Velocity35PingIdentifyPacket.class));
        assertTrue(accessor.supportsPingProbe());

        Object pkt = accessor.createPingPacket(NetOptConstants.PING_SENTINEL_MAGIC);
        assertNotNull(pkt);
        assertInstanceOf(Velocity35PingIdentifyPacket.class, pkt);
        assertTrue(accessor.isMatchingPongPacket(pkt, NetOptConstants.PING_SENTINEL_MAGIC));
        assertFalse(accessor.isMatchingPongPacket(pkt, NetOptConstants.PING_SENTINEL_MAGIC + 1));
    }

    @Test
    void supportsLegacyIntCtorAndGetIdMethod() {
        VelocityChannelAccessor accessor = new VelocityChannelAccessor(LoggerFactory.getLogger("test"));
        assertTrue(accessor.bindPingPacketClass(LegacyPingPacket.class));
        assertTrue(accessor.supportsPingProbe());

        Object pkt = accessor.createPingPacket(123456);
        assertNotNull(pkt);
        assertInstanceOf(LegacyPingPacket.class, pkt);
        assertTrue(accessor.isMatchingPongPacket(pkt, 123456));
        assertFalse(accessor.isMatchingPongPacket(pkt, 654321));
    }

    @Test
    void supportsPluginMessageClassGetterAndFieldVariants() {
        VelocityChannelAccessor accessor1 = new VelocityChannelAccessor(LoggerFactory.getLogger("test"));
        assertTrue(accessor1.bindPluginMessageClass(FakePluginMessagePacket.class));
        assertTrue(accessor1.supportsOrderedAckProbe());
        assertTrue(accessor1.isPluginMessageForChannel(new FakePluginMessagePacket(NetOptConstants.CHANNEL_ACK), NetOptConstants.CHANNEL_ACK));
        assertFalse(accessor1.isPluginMessageForChannel(new FakePluginMessagePacket("other:channel"), NetOptConstants.CHANNEL_ACK));
        assertFalse(accessor1.isPluginMessageForChannel("not-a-packet", NetOptConstants.CHANNEL_ACK));

        VelocityChannelAccessor accessor2 = new VelocityChannelAccessor(LoggerFactory.getLogger("test"));
        assertTrue(accessor2.bindPluginMessageClass(FieldOnlyPluginMessagePacket.class));
        assertTrue(accessor2.supportsOrderedAckProbe());
        assertTrue(accessor2.isPluginMessageForChannel(new FieldOnlyPluginMessagePacket(NetOptConstants.CHANNEL_ACK), NetOptConstants.CHANNEL_ACK));
        assertFalse(accessor2.isPluginMessageForChannel(new FieldOnlyPluginMessagePacket("other:channel"), NetOptConstants.CHANNEL_ACK));
    }

    /**
     * 验证 P0 ACK/Pong 竞态修复：
     * 1. ACK 先于哨兵 Pong 到达 Netty 管线（即便异步事件尚未触发 handleAck），探针绝不触发未安装回退回调，且在本地消费哨兵 Pong；
     * 2. 仅收到哨兵 Pong（原版客户端）时正常触发未安装回调并在本地消费哨兵 Pong；
     * 3. 其他非哨兵 Ping/Pong 与其他插件消息完整放行。
     */
    @Test
    void orderedPongProbePreventsFalseKickWhenAckArrivesBeforePongAndConsumesSentinel() {
        var logger = LoggerFactory.getLogger("test-probe");
        VelocityChannelAccessor accessor = new VelocityChannelAccessor(logger);
        assertTrue(accessor.bindPingPacketClass(LegacyPingPacket.class));
        assertTrue(accessor.bindPluginMessageClass(FakePluginMessagePacket.class));
        NetOptPipelineSwitcher switcher = new NetOptPipelineSwitcher(logger, null, false);

        // Case 1: 模组客户端同批次连续发 ACK + 哨兵 Pong（模拟事件异步延迟，ACK 尚未在事件线程执行）
        List<Object> downstream1 = new ArrayList<>();
        AtomicInteger unmoddedTriggers1 = new AtomicInteger();
        EmbeddedChannel ch1 = new EmbeddedChannel();
        ch1.pipeline().addLast("handler", new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                downstream1.add(msg);
            }
        });
        switcher.attachPongProbe(ch1, accessor, NetOptConstants.PING_SENTINEL_MAGIC,
                NetOptConstants.CHANNEL_ACK, unmoddedTriggers1::incrementAndGet);
        ch1.runPendingTasks();

        FakePluginMessagePacket ackPkt = new FakePluginMessagePacket(NetOptConstants.CHANNEL_ACK);
        LegacyPingPacket sentinelPong = new LegacyPingPacket(NetOptConstants.PING_SENTINEL_MAGIC);
        LegacyPingPacket unrelatedPong = new LegacyPingPacket(999999);

        ch1.writeInbound(ackPkt, sentinelPong, unrelatedPong);
        assertEquals(0, unmoddedTriggers1.get(),
                "ACK seen ahead of sentinel Pong must NOT trigger unmodded fallback/kick");
        assertEquals(List.of(ackPkt, unrelatedPong), downstream1,
                "Sentinel Pong must be consumed locally; ACK and unrelated Pong must pass through");
        assertNull(ch1.pipeline().get(NetOptPipelineSwitcher.PONG_PROBE_NAME),
                "Probe should self-remove after consuming sentinel Pong");
        ch1.finishAndReleaseAll();

        // Case 2: 原版客户端仅回复哨兵 Pong（无 ACK）-> 立即触发未安装判定且不转发哨兵 Pong
        List<Object> downstream2 = new ArrayList<>();
        AtomicInteger unmoddedTriggers2 = new AtomicInteger();
        EmbeddedChannel ch2 = new EmbeddedChannel();
        ch2.pipeline().addLast("handler", new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                downstream2.add(msg);
            }
        });
        switcher.attachPongProbe(ch2, accessor, NetOptConstants.PING_SENTINEL_MAGIC,
                NetOptConstants.CHANNEL_ACK, unmoddedTriggers2::incrementAndGet);
        ch2.runPendingTasks();

        ch2.writeInbound(new FakePluginMessagePacket("minecraft:brand"), sentinelPong);
        assertEquals(1, unmoddedTriggers2.get(), "Vanilla client replying only Pong must trigger unmodded fallback");
        assertEquals(1, downstream2.size(), "Only minecraft:brand should reach handler; sentinel Pong must be consumed");
        ch2.finishAndReleaseAll();
    }
}
