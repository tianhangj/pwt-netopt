package pwt.netopt.velocity.pipeline;

import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ServerConnection;
import io.netty.channel.Channel;
import org.slf4j.Logger;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Field;

/**
 * 集中管理 Velocity 内部对象访问的 {@link MethodHandle} 缓存（GraalVM Native Image 友好）。
 * <ul>
 *   <li>提取客户端侧 Netty {@link Channel}；</li>
 *   <li>提取后端子服侧 Netty {@link Channel}；</li>
 *   <li>可选解析 Velocity 内部 {@code PingIdentifyPacket}，兼容 Velocity 3.4/3.5 无参构造器 + {@code id} 字段以及带参构造器/getter 变体。</li>
 * </ul>
 */
public final class VelocityChannelAccessor {
    private static final String[] PING_PACKET_CANDIDATES = {
            "com.velocitypowered.proxy.protocol.packet.PingIdentifyPacket",
            "com.velocitypowered.proxy.protocol.packet.PingPacket"
    };
    private static final String[] PLUGIN_MESSAGE_PACKET_CANDIDATES = {
            "com.velocitypowered.proxy.protocol.packet.PluginMessagePacket"
    };

    private final Logger logger;
    private volatile MethodHandle playerGetConnection;
    private volatile MethodHandle serverConnGetConnection;
    private volatile MethodHandle mcConnGetChannel;

    private volatile Class<?> pingPacketClass;
    private volatile MethodHandle pingPacketIntCtor;
    private volatile MethodHandle pingPacketNoArgCtor;
    private volatile MethodHandle pingPacketSetId;
    private volatile MethodHandle pingPacketGetId;
    private volatile boolean pingPacketResolved;

    private volatile Class<?> pluginMessagePacketClass;
    private volatile MethodHandle pluginMessageGetChannel;
    private volatile boolean pluginMessageResolved;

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
        return pingPacketClass != null
                && pingPacketGetId != null
                && (pingPacketIntCtor != null || (pingPacketNoArgCtor != null && pingPacketSetId != null));
    }

    public Object createPingPacket(int magicId) {
        ensurePingPacketResolved();
        try {
            if (pingPacketIntCtor != null) {
                return pingPacketIntCtor.invoke(magicId);
            }
            if (pingPacketNoArgCtor != null && pingPacketSetId != null) {
                Object pkt = pingPacketNoArgCtor.invoke();
                pingPacketSetId.invoke(pkt, magicId);
                return pkt;
            }
            return null;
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

    /**
     * 检查是否能够按入站顺序识别 Velocity 内部 {@code PluginMessagePacket}（用于在 Netty 线程先于异步事件派发记录 ACK）。
     */
    public boolean supportsOrderedAckProbe() {
        ensurePluginMessagePacketResolved();
        return pluginMessagePacketClass != null && pluginMessageGetChannel != null;
    }

    /**
     * 判断入站解码后的 Velocity 内部包是否为指定通道名的 {@code PluginMessagePacket}。
     */
    public boolean isPluginMessageForChannel(Object msg, String expectedChannel) {
        if (msg == null || expectedChannel == null) {
            return false;
        }
        Class<?> cls = pluginMessagePacketClass;
        MethodHandle getChannel = pluginMessageGetChannel;
        if (cls == null || getChannel == null || !cls.isInstance(msg)) {
            return false;
        }
        try {
            Object ch = getChannel.invoke(msg);
            return expectedChannel.equals(ch);
        } catch (Throwable ignored) {
            return false;
        }
    }

    private synchronized void ensurePluginMessagePacketResolved() {
        if (pluginMessageResolved) {
            return;
        }
        pluginMessageResolved = true;
        for (String name : PLUGIN_MESSAGE_PACKET_CANDIDATES) {
            try {
                Class<?> cls = Class.forName(name, false, getClass().getClassLoader());
                if (bindPluginMessageClass(cls)) {
                    return;
                }
            } catch (Throwable ignored) {
            }
        }
        logger.info("[pwt-netopt] 未找到 Velocity 内部 PluginMessagePacket，为避免 ACK/Pong 竞态误踢将改用 handshake-timeout-ms 兜底。");
    }

    /**
     * 绑定目标插件消息包类（包内可见，供单元测试覆盖方法与私有字段变体）。
     */
    synchronized boolean bindPluginMessageClass(Class<?> cls) {
        MethodHandles.Lookup publicLookup = MethodHandles.publicLookup();
        MethodHandle getChannel = null;
        try {
            getChannel = publicLookup.findVirtual(cls, "getChannel", MethodType.methodType(String.class));
        } catch (Throwable ignored) {
        }
        if (getChannel == null) {
            try {
                Field channelField = cls.getDeclaredField("channel");
                if (channelField.getType() == String.class) {
                    channelField.setAccessible(true);
                    getChannel = MethodHandles.lookup().unreflectGetter(channelField);
                }
            } catch (Throwable ignored) {
            }
        }
        if (getChannel != null) {
            this.pluginMessagePacketClass = cls;
            this.pluginMessageGetChannel = getChannel;
            this.pluginMessageResolved = true;
            return true;
        }
        return false;
    }

    private synchronized void ensurePingPacketResolved() {
        if (pingPacketResolved) {
            return;
        }
        pingPacketResolved = true;
        for (String name : PING_PACKET_CANDIDATES) {
            try {
                Class<?> cls = Class.forName(name, false, getClass().getClassLoader());
                if (bindPingPacketClass(cls)) {
                    return;
                }
            } catch (Throwable ignored) {
                // 尝试下一个候选类名
            }
        }
        logger.info("[pwt-netopt] 未找到 Velocity 内部 PingIdentifyPacket，1-RTT 探测将使用 handshake-timeout-ms 兜底。");
    }

    /**
     * 绑定目标 Ping 包类（公开包内可见，便于单元测试验证 Velocity 3.5.1 与其他构造器/字段变体）。
     */
    synchronized boolean bindPingPacketClass(Class<?> cls) {
        MethodHandles.Lookup publicLookup = MethodHandles.publicLookup();
        MethodHandle intCtor = null;
        MethodHandle noArgCtor = null;
        MethodHandle getId = null;
        MethodHandle setId = null;

        try {
            intCtor = publicLookup.findConstructor(cls, MethodType.methodType(void.class, int.class));
        } catch (Throwable ignored) {
        }
        try {
            noArgCtor = publicLookup.findConstructor(cls, MethodType.methodType(void.class));
        } catch (Throwable ignored) {
        }
        try {
            getId = publicLookup.findVirtual(cls, "getId", MethodType.methodType(int.class));
        } catch (Throwable ignored) {
        }
        try {
            setId = publicLookup.findVirtual(cls, "setId", MethodType.methodType(void.class, int.class));
        } catch (Throwable ignored) {
        }

        // Velocity 3.4 / 3.5 上游 PingIdentifyPacket 仅提供无参构造器与 private int id 字段
        if (getId == null || (intCtor == null && setId == null)) {
            try {
                Field idField = cls.getDeclaredField("id");
                if (idField.getType() == int.class) {
                    idField.setAccessible(true);
                    MethodHandles.Lookup lookup = MethodHandles.lookup();
                    if (getId == null) {
                        getId = lookup.unreflectGetter(idField);
                    }
                    if (intCtor == null && setId == null) {
                        setId = lookup.unreflectSetter(idField);
                    }
                }
            } catch (Throwable ignored) {
            }
        }

        if (getId != null && (intCtor != null || (noArgCtor != null && setId != null))) {
            this.pingPacketClass = cls;
            this.pingPacketIntCtor = intCtor;
            this.pingPacketNoArgCtor = noArgCtor;
            this.pingPacketGetId = getId;
            this.pingPacketSetId = setId;
            this.pingPacketResolved = true;
            return true;
        }
        return false;
    }
}
