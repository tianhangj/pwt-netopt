package pwt.netopt.fabric.client;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import net.fabricmc.api.ClientModInitializer;
import net.fabricmc.fabric.api.client.networking.v1.ClientConfigurationConnectionEvents;
import net.fabricmc.fabric.api.client.networking.v1.ClientConfigurationNetworking;
import net.fabricmc.fabric.api.client.networking.v1.ClientPlayConnectionEvents;
import net.minecraft.network.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.ZstdNativeAvailability;
import pwt.netopt.core.protocol.AckPayload;
import pwt.netopt.core.protocol.NegotiateParamsPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.fabric.NetOptFabricMod;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.network.NetOptPayloads;
import pwt.netopt.fabric.network.NetOptPipelineHelper;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@code pwt-netopt} Fabric 客户端入口。
 * <ul>
 *   <li>严格被动协商：未收到服务端 {@code negotiate_v1} 前绝不修改 Netty Pipeline，100% 原版 Fallback；</li>
 *   <li>{@code zstd-jni} 不可用时自动清除 {@code CAP_ZSTD_STREAM} 位并由服务端决定回退策略，绝不崩溃；</li>
 *   <li>支持 v2 S2C 会话内大包缓存协商：向服务端上报客户端 {@code [cache]} 上限并取双方 {@code min}；</li>
 *   <li>收到 {@code switch_v1} 后先写出 {@code switch_ready_v1}（仍为原版帧），在其 {@link ChannelFutureListener}（EventLoop 线程）中原子替换/重建 Pipeline；</li>
 *   <li>Velocity 跨服切换仅走 {@code FLAG_RESET_DICT} 保留缓存，重新进入 {@code CONFIGURATION} 完整重协商或 {@code DISCONNECT} 时重建/清理。</li>
 * </ul>
 */
public final class NetOptFabricClientMod implements ClientModInitializer {
    private static final Logger LOGGER = LoggerFactory.getLogger("pwt_netopt/client");
    private final AtomicReference<PendingNegotiation> pending = new AtomicReference<>();

    @Override
    public void onInitializeClient() {
        boolean zstdOk = ZstdNativeAvailability.isAvailable();
        if (!zstdOk) {
            LOGGER.warn("[pwt-netopt] 客户端 zstd-jni 加载失败，将仅通告基础能力并由服务端决定是否保留原版压缩。");
        }

        ClientConfigurationNetworking.registerGlobalReceiver(NetOptPayloads.NEGOTIATE_TYPE, (msg, context) -> {
            NegotiatePayload serverNeg = msg.payload();
            if (serverNeg.protocolVersion() != NetOptConstants.PROTOCOL_VERSION) {
                LOGGER.warn("[pwt-netopt] 服务端协议版本不兼容 ({}), 保持原版连接。", serverNeg.protocolVersion());
                pending.set(null);
                return;
            }

            NetOptFabricConfig cfg = NetOptFabricMod.getConfig();
            boolean cacheEnabled = cfg == null || cfg.cacheEnabled();
            boolean largeSplitEnabled = cfg == null || cfg.largeSplitEnabled();
            boolean cdcCacheEnabled = cfg == null || cfg.cdcCacheEnabled();
            int clientMaxSlots = cfg != null ? cfg.cacheMaxSlots() : NetOptConstants.DEFAULT_CDC_CACHE_MAX_SLOTS;
            int clientMaxCacheBytes = cfg != null ? cfg.cacheMaxBytes() : NetOptConstants.DEFAULT_CACHE_MAX_BYTES;

            boolean supportsExt = serverNeg.supportsExtParams();
            byte localCaps = NetOptConstants.CAP_BATCH_FRAME;
            if (zstdOk) {
                localCaps |= NetOptConstants.CAP_ZSTD_STREAM;
            }

            NetOptCodecConfig.SessionCacheConfig negotiatedCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
            if (cacheEnabled && serverNeg.supportsSessionCache()) {
                if (supportsExt) {
                    // 扩展参数将由服务端在 params_v2 中确认，此处声明能力并通过 ack_v1 上报客户端上限
                    localCaps |= NetOptConstants.CAP_SESSION_CACHE;
                } else {
                    // 兼容旧版 cff4468 服务端（在 negotiate_v1 尾部内联携带参数）
                    negotiatedCache = serverNeg.sessionCache().intersectClientLimits(clientMaxSlots, clientMaxCacheBytes);
                    if (negotiatedCache.enabled()) {
                        localCaps |= NetOptConstants.CAP_SESSION_CACHE;
                    }
                }
            }
            if (largeSplitEnabled && serverNeg.supportsLargeSplit()) {
                localCaps |= NetOptConstants.CAP_LARGE_SPLIT;
            }
            if (cdcCacheEnabled
                    && (localCaps & NetOptConstants.CAP_LARGE_SPLIT) != 0
                    && (localCaps & NetOptConstants.CAP_SESSION_CACHE) != 0
                    && serverNeg.supportsCdcCache()) {
                localCaps |= NetOptConstants.CAP_CDC_CACHE;
            }
            if (supportsExt
                    && (localCaps & (NetOptConstants.CAP_SESSION_CACHE | NetOptConstants.CAP_LARGE_SPLIT)) != 0) {
                localCaps |= NetOptConstants.CAP_EXT_PARAMS;
            }

            byte acceptedCaps = (byte) (serverNeg.caps() & localCaps);
            if ((acceptedCaps & (NetOptConstants.CAP_ZSTD_STREAM | NetOptConstants.CAP_BATCH_FRAME)) == 0) {
                pending.set(null);
                return;
            }
            boolean awaitingParamsV2 = (acceptedCaps & NetOptConstants.CAP_EXT_PARAMS) != 0;
            if ((acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
                negotiatedCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
            }
            if ((acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) == 0
                    || (acceptedCaps & NetOptConstants.CAP_LARGE_SPLIT) == 0) {
                acceptedCaps = (byte) (acceptedCaps & ~NetOptConstants.CAP_CDC_CACHE);
            }

            Connection conn = extractConnection(context.packetListener());
            if (conn == null) {
                conn = extractConnection(context.client().getConnection());
            }
            Channel ch = (conn instanceof ConnectionDuck duck) ? duck.netopt$getChannel() : null;
            pending.set(new PendingNegotiation(
                    acceptedCaps,
                    serverNeg.windowLog(),
                    serverNeg.maxBatchBytes(),
                    negotiatedCache,
                    serverNeg.largeWindowLog(),
                    awaitingParamsV2,
                    clientMaxSlots,
                    clientMaxCacheBytes,
                    ch,
                    conn
            ));

            boolean reportCacheLimits = (acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0;
            AckPayload ack = reportCacheLimits
                    ? new AckPayload(NetOptConstants.PROTOCOL_VERSION, acceptedCaps, clientMaxSlots, clientMaxCacheBytes)
                    : new AckPayload(NetOptConstants.PROTOCOL_VERSION, acceptedCaps);
            context.responseSender().sendPacket(new NetOptPayloads.AckCustomPayload(ack));
        });

        ClientConfigurationNetworking.registerGlobalReceiver(NetOptPayloads.PARAMS_V2_TYPE, (msg, context) -> {
            PendingNegotiation current = pending.get();
            if (current == null || !current.awaitingParamsV2) {
                return;
            }
            NegotiateParamsPayload params = msg.payload();
            if (params.protocolVersion() != NetOptConstants.PROTOCOL_VERSION) {
                LOGGER.warn("[pwt-netopt] params_v2 协议版本不兼容 ({}), 保持原版连接。", params.protocolVersion());
                pending.set(null);
                return;
            }

            // 服务端仅允许收敛能力位，严禁扩展客户端未声明支持的能力
            byte confirmedCaps = (byte) (params.negotiatedCaps() & current.acceptedCaps);
            if ((confirmedCaps & (NetOptConstants.CAP_ZSTD_STREAM | NetOptConstants.CAP_BATCH_FRAME)) == 0) {
                pending.set(null);
                return;
            }

            NetOptCodecConfig.SessionCacheConfig confirmedCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
            if ((confirmedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0 && params.supportsSessionCache()) {
                NetOptCodecConfig.SessionCacheConfig serverCache = params.sessionCache();
                if (serverCache.maxSlots() > current.clientMaxSlots
                        || serverCache.maxCacheBytes() > current.clientMaxCacheBytes) {
                    LOGGER.warn("[pwt-netopt] params_v2 缓存上限超过客户端声明 (slots={}/{}, bytes={}/{}), 拒绝切换。",
                            serverCache.maxSlots(), current.clientMaxSlots,
                            serverCache.maxCacheBytes(), current.clientMaxCacheBytes);
                    pending.set(null);
                    return;
                }
                confirmedCache = serverCache;
            } else {
                confirmedCaps = (byte) (confirmedCaps & ~(NetOptConstants.CAP_SESSION_CACHE | NetOptConstants.CAP_CDC_CACHE));
            }
            if ((confirmedCaps & NetOptConstants.CAP_LARGE_SPLIT) == 0) {
                confirmedCaps = (byte) (confirmedCaps & ~NetOptConstants.CAP_CDC_CACHE);
            }

            pending.compareAndSet(current, new PendingNegotiation(
                    confirmedCaps,
                    current.windowLog,
                    current.maxBatchBytes,
                    confirmedCache,
                    params.largeWindowLog(),
                    false,
                    current.clientMaxSlots,
                    current.clientMaxCacheBytes,
                    current.channel,
                    current.connection
            ));
        });

        ClientConfigurationNetworking.registerGlobalReceiver(NetOptPayloads.SWITCH_TYPE, (msg, context) -> {
            PendingNegotiation neg = pending.getAndSet(null);
            if (neg == null || neg.channel == null || !neg.channel.isActive()) {
                return;
            }
            if (neg.awaitingParamsV2) {
                LOGGER.warn("[pwt-netopt] 收到 switch_v1 时未收到预期的 params_v2 确认，放弃切换以保持原版连接。");
                return;
            }
            Channel ch = neg.channel;
            NetOptCodecConfig codecConfig = NetOptCodecConfig.fromNegotiatedCaps(
                    neg.acceptedCaps, neg.windowLog, neg.maxBatchBytes, neg.sessionCache, neg.largeWindowLog);
            boolean debug = NetOptFabricMod.getConfig() != null && NetOptFabricMod.getConfig().debugPipeline();

            // 严禁提前修改 Pipeline：先用原版帧写出 switch_ready_v1，待写出完成回调（EventLoop）再原子切换/重建
            context.responseSender().sendPacket(
                    NetOptPayloads.SwitchReadyCustomPayload.INSTANCE,
                    (ChannelFutureListener) future -> {
                        if (future.isSuccess() && ch.isActive()) {
                            try {
                                NetOptPipelineHelper.switchClientPipeline(ch, codecConfig, debug);
                                if (neg.connection instanceof ConnectionDuck duck) {
                                    duck.netopt$markNetOptActive();
                                }
                            } catch (Throwable t) {
                                LOGGER.error("[pwt-netopt] 客户端切换 Pipeline 失败，关闭连接防止半切换状态。", t);
                                ch.close();
                            }
                        }
                    }
            );
        });

        ClientPlayConnectionEvents.JOIN.register((handler, sender, client) -> pending.set(null));
        ClientConfigurationConnectionEvents.DISCONNECT.register((handler, client) ->
                cleanupOnDisconnect(handler, client.getConnection()));
        ClientPlayConnectionEvents.DISCONNECT.register((handler, client) ->
                cleanupOnDisconnect(handler, client.getConnection()));
    }

    private void cleanupOnDisconnect(Object handler, Object fallbackConn) {
        PendingNegotiation prev = pending.getAndSet(null);
        Channel ch = prev != null ? prev.channel : null;
        if (ch == null) {
            Connection conn = extractConnection(handler);
            if (conn == null) {
                conn = extractConnection(fallbackConn);
            }
            if (conn instanceof ConnectionDuck duck) {
                ch = duck.netopt$getChannel();
            }
        }
        if (ch != null) {
            NetOptPipelineHelper.clearClientSessionCache(ch);
        }
    }

    private static Connection extractConnection(Object handler) {
        if (handler == null) {
            return null;
        }
        if (handler instanceof Connection c) {
            return c;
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

    private record PendingNegotiation(
            byte acceptedCaps,
            byte windowLog,
            int maxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig sessionCache,
            byte largeWindowLog,
            boolean awaitingParamsV2,
            int clientMaxSlots,
            int clientMaxCacheBytes,
            Channel channel,
            Connection connection
    ) {}
}
