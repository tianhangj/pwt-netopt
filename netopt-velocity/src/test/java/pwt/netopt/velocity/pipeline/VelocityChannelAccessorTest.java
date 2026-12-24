package pwt.netopt.velocity.pipeline;

import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.protocol.NetOptConstants;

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
}
