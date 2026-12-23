package pwt.netopt.fabric;

import io.netty.channel.Channel;
import net.fabricmc.api.ModInitializer;
import net.fabricmc.fabric.api.event.lifecycle.v1.ServerTickEvents;
import net.fabricmc.fabric.api.networking.v1.PayloadTypeRegistry;
import net.fabricmc.fabric.api.networking.v1.ServerConfigurationConnectionEvents;
import net.fabricmc.fabric.api.networking.v1.ServerConfigurationNetworking;
import net.fabricmc.loader.api.FabricLoader;
import net.minecraft.network.Connection;
import net.minecraft.network.chat.Component;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.network.NetOptPayloads;
import pwt.netopt.fabric.network.NetOptPipelineHelper;
import pwt.netopt.fabric.server.AsyncSendQueue;

import java.lang.reflect.Field;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * {@code pwt-netopt} Fabric 双端主入口。
 */
public final class NetOptFabricMod implements ModInitializer {
    public static final String MOD_ID = "pwt_netopt";
    private static final Logger LOGGER = LoggerFactory.getLogger(MOD_ID);
    private static final Set<AsyncSendQueue> ACTIVE_QUEUES = ConcurrentHashMap.newKeySet();
    private static NetOptFabricConfig config;

    @Override
    public void onInitialize() {
        config = new NetOptFabricConfig(FabricLoader.getInstance().getConfigDir());
        try {
            config.load();
        } catch (Exception e) {
            LOGGER.warn("[pwt-netopt] 加载配置失败，使用默认值: {}", e.getMessage());
        }

        // 注册 CONFIGURATION 阶段 4 个握手载荷
        PayloadTypeRegistry.clientboundConfiguration().register(
                NetOptPayloads.NEGOTIATE_TYPE, NetOptPayloads.NegotiateCustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.serverboundConfiguration().register(
                NetOptPayloads.ACK_TYPE, NetOptPayloads.AckCustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.clientboundConfiguration().register(
                NetOptPayloads.SWITCH_TYPE, NetOptPayloads.SwitchCustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.serverboundConfiguration().register(
                NetOptPayloads.SWITCH_READY_TYPE, NetOptPayloads.SwitchReadyCustomPayload.STREAM_CODEC);

        // Tick 结束统一唤醒所有在线连接的异步发包队列（并向 Velocity 提供天然 Tick 边界）
        ServerTickEvents.END_SERVER_TICK.register(server -> {
            for (AsyncSendQueue queue : ACTIVE_QUEUES) {
                queue.signalTickFlush();
            }
        });

        // STANDALONE 直连模式：注册服务端 CONFIGURATION 握手逻辑
        registerStandaloneHandshake();

        LOGGER.info("[pwt-netopt] Fabric 模块已初始化 (mode={}, asyncSend={}, zstd={})",
                config.serverMode(), config.asyncSendEnabled(), ZstdNativeAvailability.isAvailable());
    }

    private void registerStandaloneHandshake() {
        ServerConfigurationNetworking.registerGlobalReceiver(NetOptPayloads.ACK_TYPE, (payload, context) -> {
            if (config.isBehindVelocity()) {
                return;
            }
            if (payload.payload().protocolVersion() != NetOptConstants.PROTOCOL_VERSION) {
                context.responseSender().disconnect(Component.literal("pwt-netopt protocol version mismatch"));
                return;
            }
            byte serverCaps = config.codecConfig().zstdEnabled() ? NetOptConstants.CAP_ALL : NetOptConstants.CAP_BATCH_FRAME;
            byte negotiated = (byte) (serverCaps & payload.payload().acceptedCaps());
            if (negotiated == 0) {
                return;
            }
            Channel ch = extractChannelFromListener(context.packetListener());
            if (ch != null) {
                ch.attr(StandaloneKeys.NEGOTIATED_CAPS).set(negotiated);
                context.responseSender().sendPacket(NetOptPayloads.SwitchCustomPayload.INSTANCE);
            }
        });

        ServerConfigurationNetworking.registerGlobalReceiver(NetOptPayloads.SWITCH_READY_TYPE, (payload, context) -> {
            if (config.isBehindVelocity()) {
                return;
            }
            Channel ch = extractChannelFromListener(context.packetListener());
            if (ch == null) {
                return;
            }
            Byte caps = ch.attr(StandaloneKeys.NEGOTIATED_CAPS).getAndSet(null);
            if (caps == null) {
                return;
            }
            NetOptCodecConfig base = config.codecConfig();
            NetOptCodecConfig activeCfg = NetOptCodecConfig.fromNegotiatedCaps(
                    caps, base.windowLog(), base.maxBatchBytes());
            NetOptPipelineHelper.switchServerPipeline(ch, activeCfg, config.debugPipeline());
            Connection conn = extractConnectionFromListener(context.packetListener());
            if (conn instanceof ConnectionDuck duck) {
                duck.netopt$markNetOptActive();
            }
        });

        ServerConfigurationConnectionEvents.CONFIGURE.register((handler, server) -> {
            if (config.isBehindVelocity()) {
                return;
            }
            if (!ServerConfigurationNetworking.canSend(handler, NetOptPayloads.NEGOTIATE_TYPE)) {
                if (config.standaloneRequired()) {
                    Connection conn = extractConnectionFromListener(handler);
                    if (conn != null) {
                        conn.disconnect(Component.literal("本服务器需要安装 pwt-netopt 模组。"));
                    }
                }
                return;
            }
            NetOptCodecConfig base = config.codecConfig();
            NegotiatePayload neg = NegotiatePayload.createDefault(base.zstdEnabled(), base.maxBatchBytes());
            ServerConfigurationNetworking.send(handler, new NetOptPayloads.NegotiateCustomPayload(neg));

            if (config.standaloneRequired()) {
                Channel ch = extractChannelFromListener(handler);
                if (ch != null) {
                    ch.eventLoop().schedule(() -> {
                        Connection conn = extractConnectionFromListener(handler);
                        if (conn instanceof ConnectionDuck duck && !duck.netopt$isNetOptActive() && ch.isActive()) {
                            conn.disconnect(Component.literal("本服务器需要安装 pwt-netopt 模组。"));
                        }
                    }, config.standaloneHandshakeTimeoutMs(), TimeUnit.MILLISECONDS);
                }
            }
        });
    }

    private static Connection extractConnectionFromListener(Object handler) {
        if (handler == null) {
            return null;
        }
        Class<?> cls = handler.getClass();
        while (cls != null && cls != Object.class) {
            for (Field f : cls.getDeclaredFields()) {
                if (Connection.class.isAssignableFrom(f.getType())) {
                    try {
                        f.setAccessible(true);
                        return (Connection) f.get(handler);
                    } catch (Throwable ignored) {
                    }
                }
            }
            cls = cls.getSuperclass();
        }
        return null;
    }

    private static Channel extractChannelFromListener(Object handler) {
        Connection conn = extractConnectionFromListener(handler);
        return (conn instanceof ConnectionDuck duck) ? duck.netopt$getChannel() : null;
    }

    public static NetOptFabricConfig getConfig() {
        return config;
    }

    public static void registerQueue(AsyncSendQueue queue) {
        ACTIVE_QUEUES.add(queue);
    }

    public static void unregisterQueue(AsyncSendQueue queue) {
        ACTIVE_QUEUES.remove(queue);
    }

    private static final class StandaloneKeys {
        static final io.netty.util.AttributeKey<Byte> NEGOTIATED_CAPS =
                io.netty.util.AttributeKey.valueOf("pwt_netopt:negotiated_caps");
    }
}
