package pwt.netopt.fabric;

import io.netty.channel.Channel;
import net.fabricmc.api.ModInitializer;
import net.fabricmc.fabric.api.event.lifecycle.v1.ServerLifecycleEvents;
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
import pwt.netopt.core.protocol.NegotiateParamsPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.network.NetOptPayloads;
import pwt.netopt.fabric.network.NetOptPipelineHelper;
import pwt.netopt.fabric.server.AsyncSendQueue;
import pwt.netopt.fabric.server.BroadcastSerializationCache;
import pwt.netopt.fabric.server.FlushConsolidator;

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
    private static volatile NetOptFabricConfig config;
    private static volatile Object broadcastShareScope;
    private static volatile BroadcastSerializationCache broadcastCache = new BroadcastSerializationCache(
            NetOptFabricConfig.DEFAULT_BROADCAST_CACHE_MAX_ENTRIES,
            NetOptFabricConfig.DEFAULT_BROADCAST_CACHE_MAX_BYTES
    );

    @Override
    public void onInitialize() {
        config = new NetOptFabricConfig(FabricLoader.getInstance().getConfigDir());
        try {
            config.load();
        } catch (Exception e) {
            LOGGER.warn("[pwt-netopt] 加载配置失败，使用默认值: {}", e.getMessage());
        }
        broadcastCache = new BroadcastSerializationCache(config);

        // 注册 CONFIGURATION 阶段握手载荷（含 versioned params_v2）
        PayloadTypeRegistry.clientboundConfiguration().register(
                NetOptPayloads.NEGOTIATE_TYPE, NetOptPayloads.NegotiateCustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.clientboundConfiguration().register(
                NetOptPayloads.PARAMS_V2_TYPE, NetOptPayloads.ParamsV2CustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.serverboundConfiguration().register(
                NetOptPayloads.ACK_TYPE, NetOptPayloads.AckCustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.clientboundConfiguration().register(
                NetOptPayloads.SWITCH_TYPE, NetOptPayloads.SwitchCustomPayload.STREAM_CODEC);
        PayloadTypeRegistry.serverboundConfiguration().register(
                NetOptPayloads.SWITCH_READY_TYPE, NetOptPayloads.SwitchReadyCustomPayload.STREAM_CODEC);

        // 绑定服务器主线程与共享注册表作用域，并在 Tick 末统一执行 Flush 合并与广播缓存全量释放（严禁跨 Tick 滞留）
        ServerLifecycleEvents.SERVER_STARTING.register(server -> {
            broadcastShareScope = server.registryAccess();
            broadcastCache.setMainThread(server.getRunningThread());
        });
        ServerTickEvents.START_SERVER_TICK.register(server -> {
            if (broadcastShareScope == null) {
                broadcastShareScope = server.registryAccess();
            }
            broadcastCache.setMainThread(Thread.currentThread());
        });
        ServerTickEvents.END_SERVER_TICK.register(server -> {
            try {
                FlushConsolidator.flushAllDirty();
                for (AsyncSendQueue queue : ACTIVE_QUEUES) {
                    queue.signalTickFlush();
                }
            } finally {
                broadcastCache.clearAndRelease();
            }
        });
        ServerLifecycleEvents.SERVER_STOPPING.register(server -> {
            try {
                FlushConsolidator.flushAllDirty();
            } finally {
                broadcastShareScope = null;
                broadcastCache.clearAndRelease();
                broadcastCache.setMainThread(null);
            }
        });
        ServerLifecycleEvents.SERVER_STOPPED.register(server -> {
            broadcastShareScope = null;
            broadcastCache.clearAndRelease();
            broadcastCache.setMainThread(null);
        });

        // STANDALONE 直连模式：注册服务端 CONFIGURATION 握手逻辑
        registerStandaloneHandshake();

        LOGGER.info("[pwt-netopt] Fabric 模块已初始化 (mode={}, sendMode={}, flushThreshold={}, broadcastCache={}, windowLog={}, level={}, zstd={}, largeSplit={}, cdc={}, sessionCache={}({}slots/{}MB))",
                config.serverMode(),
                config.sendMode(),
                config.flushConsolidationThreshold(),
                config.broadcastCacheEnabled(),
                config.codecConfig().windowLog(),
                config.codecConfig().compressionLevel(),
                ZstdNativeAvailability.isAvailable(),
                config.largeSplitEnabled(),
                config.cdcCacheEnabled(),
                config.cacheEnabled(),
                config.cacheMaxSlots(),
                config.cacheMaxMb());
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
            Channel ch = extractChannelFromListener(context.packetListener());
            if (ch == null || !ch.isActive()) {
                return;
            }
            StandaloneNegotiation snapshot = ch.attr(StandaloneKeys.NEGOTIATION_SNAPSHOT).get();
            if (snapshot == null) {
                return;
            }
            ch.attr(StandaloneKeys.MOD_VERIFIED).set(Boolean.TRUE);

            byte serverCaps = snapshot.announcedCaps();
            var ack = payload.payload();
            byte negotiated = (byte) (serverCaps & ack.acceptedCaps());
            if ((negotiated & (NetOptConstants.CAP_ZSTD_STREAM | NetOptConstants.CAP_BATCH_FRAME)) == 0) {
                ch.attr(StandaloneKeys.NEGOTIATION_SNAPSHOT).set(null);
                return;
            }
            // P1-4：缺少 Zstd 时默认不降级为无压缩 batch-only，优先保留原版 zlib 压缩，同时已满足模组安装校验
            if ((negotiated & NetOptConstants.CAP_ZSTD_STREAM) == 0 && !config.allowBatchOnlyFallback()) {
                LOGGER.warn("[pwt-netopt] STANDALONE 协商结果不含 Zstd (caps=0x{}), 保留原版压缩不切换传输层。",
                        String.format("%02X", negotiated));
                ch.attr(StandaloneKeys.NEGOTIATION_SNAPSHOT).set(null);
                return;
            }
            boolean useExtParams = (negotiated & NetOptConstants.CAP_EXT_PARAMS) != 0;
            NetOptCodecConfig.SessionCacheConfig effectiveCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
            if ((negotiated & NetOptConstants.CAP_SESSION_CACHE) != 0 && snapshot.announcedSessionCache().enabled()) {
                effectiveCache = useExtParams
                        ? snapshot.announcedSessionCache().intersectClientLimits(ack.maxSlots(), ack.maxCacheBytes())
                        : snapshot.announcedSessionCache().intersectLegacyV2Client(ack.maxSlots(), ack.maxCacheBytes());
                if (!effectiveCache.enabled()) {
                    negotiated = (byte) (negotiated & ~NetOptConstants.CAP_SESSION_CACHE);
                }
            } else {
                negotiated = (byte) (negotiated & ~NetOptConstants.CAP_SESSION_CACHE);
            }
            if ((negotiated & NetOptConstants.CAP_LARGE_SPLIT) == 0
                    || (negotiated & NetOptConstants.CAP_SESSION_CACHE) == 0) {
                negotiated = (byte) (negotiated & ~NetOptConstants.CAP_CDC_CACHE);
            }
            ch.attr(StandaloneKeys.NEGOTIATED_CAPS).set(negotiated);
            ch.attr(StandaloneKeys.NEGOTIATED_CACHE).set(effectiveCache);
            if (useExtParams) {
                NegotiateParamsPayload paramsPayload = new NegotiateParamsPayload(
                        NetOptConstants.PROTOCOL_VERSION,
                        negotiated,
                        effectiveCache,
                        snapshot.largeWindowLog()
                );
                context.responseSender().sendPacket(new NetOptPayloads.ParamsV2CustomPayload(paramsPayload));
            }
            context.responseSender().sendPacket(NetOptPayloads.SwitchCustomPayload.INSTANCE);
        });

        ServerConfigurationNetworking.registerGlobalReceiver(NetOptPayloads.SWITCH_READY_TYPE, (payload, context) -> {
            if (config.isBehindVelocity()) {
                return;
            }
            Channel ch = extractChannelFromListener(context.packetListener());
            if (ch == null || !ch.isActive()) {
                return;
            }
            Byte caps = ch.attr(StandaloneKeys.NEGOTIATED_CAPS).getAndSet(null);
            NetOptCodecConfig.SessionCacheConfig negotiatedCache = ch.attr(StandaloneKeys.NEGOTIATED_CACHE).getAndSet(null);
            StandaloneNegotiation snapshot = ch.attr(StandaloneKeys.NEGOTIATION_SNAPSHOT).getAndSet(null);
            if (caps == null || snapshot == null) {
                return;
            }
            NetOptCodecConfig activeCfg = snapshot.codecSnapshot().withNegotiated(
                    caps, snapshot.windowLog(), snapshot.maxBatchBytes(), negotiatedCache, snapshot.largeWindowLog());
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
            Channel ch = extractChannelFromListener(handler);
            if (ch == null || !ch.isActive()) {
                return;
            }
            NetOptCodecConfig base = config.codecConfig();
            NegotiatePayload neg = NegotiatePayload.create(
                    base.zstdEnabled(), base.windowLog(), base.maxBatchBytes(), base.sessionCache(), base.largePacket());
            ch.attr(StandaloneKeys.MOD_VERIFIED).set(Boolean.FALSE);
            ch.attr(StandaloneKeys.NEGOTIATION_SNAPSHOT).set(
                    new StandaloneNegotiation(
                            base, neg.caps(), neg.windowLog(), neg.maxBatchBytes(), neg.sessionCache(), neg.largeWindowLog()));
            ServerConfigurationNetworking.send(handler, new NetOptPayloads.NegotiateCustomPayload(neg));

            if (config.standaloneRequired()) {
                ch.eventLoop().schedule(() -> {
                    Connection conn = extractConnectionFromListener(handler);
                    boolean verified = Boolean.TRUE.equals(ch.attr(StandaloneKeys.MOD_VERIFIED).get());
                    if (conn instanceof ConnectionDuck duck && !duck.netopt$isNetOptActive() && !verified && ch.isActive()) {
                        conn.disconnect(Component.literal("本服务器需要安装 pwt-netopt 模组。"));
                    }
                }, config.standaloneHandshakeTimeoutMs(), TimeUnit.MILLISECONDS);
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

    public static BroadcastSerializationCache getBroadcastCache() {
        return broadcastCache;
    }

    public static Object getBroadcastShareScope() {
        return broadcastShareScope;
    }

    public static void registerQueue(AsyncSendQueue queue) {
        ACTIVE_QUEUES.add(queue);
    }

    public static void unregisterQueue(AsyncSendQueue queue) {
        ACTIVE_QUEUES.remove(queue);
    }

    private record StandaloneNegotiation(
            NetOptCodecConfig codecSnapshot,
            byte announcedCaps,
            byte windowLog,
            int maxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig announcedSessionCache,
            byte largeWindowLog
    ) {}

    private static final class StandaloneKeys {
        static final io.netty.util.AttributeKey<Byte> NEGOTIATED_CAPS =
                io.netty.util.AttributeKey.valueOf("pwt_netopt:negotiated_caps");
        static final io.netty.util.AttributeKey<NetOptCodecConfig.SessionCacheConfig> NEGOTIATED_CACHE =
                io.netty.util.AttributeKey.valueOf("pwt_netopt:negotiated_cache");
        static final io.netty.util.AttributeKey<StandaloneNegotiation> NEGOTIATION_SNAPSHOT =
                io.netty.util.AttributeKey.valueOf("pwt_netopt:negotiation_snapshot");
        static final io.netty.util.AttributeKey<Boolean> MOD_VERIFIED =
                io.netty.util.AttributeKey.valueOf("pwt_netopt:mod_verified");
    }
}
