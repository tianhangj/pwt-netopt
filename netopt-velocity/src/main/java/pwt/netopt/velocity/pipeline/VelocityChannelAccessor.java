package pwt.netopt.velocity.pipeline;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ServerConnection;
import io.netty.channel.Channel;
import org.slf4j.Logger;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/**
 * 集中管理 Velocity 内部对象访问的 {@link MethodHandle} 缓存（GraalVM Native Image 友好）。
 * <ul>
 *   <li>提取客户端侧 Netty {@link Channel}；</li>
 *   <li>提取后端子服侧 Netty {@link Channel}；</li>
 *   <li>可选解析 Velocity 内部 {@code PingIdentifyPacket}，用于 CONFIGURATION 阶段 1-RTT 瞬时探测。</li>
 * </ul>
 */
public final class VelocityChannelAccessor {
    private static final String[] PING_PACKET_CANDIDATES = {
            "com.velocitypowered.proxy.protocol.packet.PingIdentifyPacket",
            "com.velocitypowered.proxy.protocol.packet.PingPacket"
    };

    private final Logger logger;
    private volatile MethodHandle playerGetConnection;
    private volatile MethodHandle serverConnGetConnection;
    private volatile MethodHandle mcConnGetChannel;

    private volatile Class<?> pingPacketClass;
    private volatile MethodHandle pingPacketCtor;
    private volatile MethodHandle pingPacketGetId;
    private volatile boolean pingPacketResolved;

    public VelocityChannelAccessor(Logger logger) {
        this.logger = logger;
    }

    public Channel getClientChannel(Player player) {
        try {
            if (playerGetConnection == null) {
                MethodHandles.Lookup lookup = MethodHandles.publicLookup();
                playerGetConnection = lookup.findVirtual(
                        player.getClass(),
                        "getConnection",
                        MethodType.methodType(player.getClass().getMethod("getConnection").getReturnType())
                );
            }
            Object mcConn = playerGetConnection.invoke(player);
            if (mcConn == null) {
                return null;
            }
            return invokeGetChannel(mcConn);
        } catch (Throwable t) {
            logger.error("[pwt-netopt] 无法从 Velocity Player 获取 Netty Channel，请检查 Velocity 版本兼容性。", t);
            return null;
        }
    }

    public Channel getBackendChannel(ServerConnection serverConnection) {
        try {
            if (serverConnGetConnection == null) {
                MethodHandles.Lookup lookup = MethodHandles.publicLookup();
                serverConnGetConnection = lookup.findVirtual(
                        serverConnection.getClass(),
                        "getConnection",
                        MethodType.methodType(serverConnection.getClass().getMethod("getConnection").getReturnType())
                );
            }
            Object mcConn = serverConnGetConnection.invoke(serverConnection);
            if (mcConn == null) {
                return null;
            }
            return invokeGetChannel(mcConn);
        } catch (Throwable t) {
            logger.debug("[pwt-netopt] 无法从 Velocity ServerConnection 获取后端 Channel: {}", t.toString());
            return null;
        }
    }

    private Channel invokeGetChannel(Object mcConn) throws Throwable {
        MethodHandle mh = mcConnGetChannel;
        if (mh == null) {
            MethodHandles.Lookup lookup = MethodHandles.publicLookup();
            mh = lookup.findVirtual(mcConn.getClass(), "getChannel", MethodType.methodType(Channel.class));
            mcConnGetChannel = mh;
        }
        return (Channel) mh.invoke(mcConn);
    }

    public boolean supportsPingProbe() {
        ensurePingPacketResolved();
        return pingPacketClass != null && pingPacketCtor != null && pingPacketGetId != null;
    }

    public Object createPingPacket(int magicId) {
        ensurePingPacketResolved();
        if (pingPacketCtor == null) {
            return null;
        }
        try {
            return pingPacketCtor.invoke(magicId);
        } catch (Throwable t) {
            logger.debug("[pwt-netopt] 构造 PingIdentifyPacket 失败: {}", t.toString());
            return null;
        }
    }

    public boolean isMatchingPongPacket(Object msg, int expectedMagicId) {
        Class<?> cls = pingPacketClass;
        MethodHandle getId = pingPacketGetId;
        if (cls == null || getId == null || !cls.isInstance(msg)) {
            return false;
        }
        try {
            return ((int) getId.invoke(msg)) == expectedMagicId;
        } catch (Throwable ignored) {
            return false;
        }
    }

    private synchronized void ensurePingPacketResolved() {
        if (pingPacketResolved) {
            return;
        }
        pingPacketResolved = true;
        MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        for (String name : PING_PACKET_CANDIDATES) {
            try {
                Class<?> cls = Class.forName(name, false, getClass().getClassLoader());
                MethodHandle ctor = lookup.findConstructor(cls, MethodType.methodType(void.class, int.class));
                MethodHandle getId = lookup.findVirtual(cls, "getId", MethodType.methodType(int.class));
                this.pingPacketClass = cls;
                this.pingPacketCtor = ctor;
                this.pingPacketGetId = getId;
                return;
            } catch (Throwable ignored) {
                // 尝试下一个候选类名
            }
        }
        logger.info("[pwt-netopt] 未找到 Velocity 内部 PingIdentifyPacket，1-RTT 探测将使用 handshake-timeout-ms 兜底。");
    }
}
