package pwt.netopt.velocity.pipeline;

import com.velocitypowered.api.proxy.Player;
import io.netty.channel.Channel;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.protocol.NetOptConstants;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 单个 Velocity 玩家的 NetOpt 会话状态机：
 * <pre>
 * NEW → NEGOTIATING → SWITCHING → ACTIVE (NETOPT)
 *                   ↘ VANILLA_FALLBACK
 *                   ↘ DISCONNECTED
 * </pre>
 */
public final class NetOptSession {
    public enum State {
        NEW,
        NEGOTIATING,
        SWITCHING,
        ACTIVE,
        VANILLA_FALLBACK,
        DISCONNECTED
    }

    /**
     * 握手开始时固化的不可变协商快照，确保 reload 等运行时配置变更不会导致双端参数不一致。
     */
    public record NegotiationSnapshot(
            NetOptCodecConfig codecConfig,
            byte announcedCaps,
            byte announcedWindowLog,
            int announcedMaxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig announcedSessionCache,
            byte announcedLargeWindowLog
    ) {
        public NegotiationSnapshot(
                NetOptCodecConfig codecConfig,
                byte announcedCaps,
                byte announcedWindowLog,
                int announcedMaxBatchBytes
        ) {
            this(
                    codecConfig,
                    announcedCaps,
                    announcedWindowLog,
                    announcedMaxBatchBytes,
                    codecConfig != null ? codecConfig.sessionCache() : NetOptCodecConfig.SessionCacheConfig.DISABLED
            );
        }

        public NegotiationSnapshot(
                NetOptCodecConfig codecConfig,
                byte announcedCaps,
                byte announcedWindowLog,
                int announcedMaxBatchBytes,
                NetOptCodecConfig.SessionCacheConfig announcedSessionCache
        ) {
            this(
                    codecConfig,
                    announcedCaps,
                    announcedWindowLog,
                    announcedMaxBatchBytes,
                    announcedSessionCache,
                    codecConfig != null && codecConfig.largePacket().enabled()
                            ? (byte) codecConfig.largePacket().windowLog()
                            : (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG
            );
        }

        public NegotiationSnapshot {
            if (announcedSessionCache == null) {
                announcedSessionCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
            }
        }
    }

    private final Player player;
    private final UUID uuid;
    private final String username;
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);
    private volatile String currentServerName = "unknown";
    private volatile byte acceptedCaps;
    private volatile NetOptCodecConfig.SessionCacheConfig negotiatedSessionCache =
            NetOptCodecConfig.SessionCacheConfig.DISABLED;
    private volatile NegotiationSnapshot negotiationSnapshot;
    private volatile NetOptBatchZstdEncoder activeEncoder;
    private volatile Channel clientChannel;
    private volatile Channel backendChannel;
    private volatile CompletableFuture<Void> negotiationFuture;
    private volatile Runnable timeoutCanceller;
    private volatile boolean probeAttached;

    public NetOptSession(Player player) {
        this.player = player;
        this.uuid = player.getUniqueId();
        this.username = player.getUsername();
    }

    public Player player() {
        return player;
    }

    public UUID uuid() {
        return uuid;
    }

    public String username() {
        return username;
    }

    public State state() {
        return state.get();
    }

    public boolean compareAndSetState(State expected, State next) {
        return state.compareAndSet(expected, next);
    }

    public void forceState(State next) {
        state.set(next);
    }

    public String protocolMode() {
        return state.get() == State.ACTIVE ? "NETOPT" : "VANILLA";
    }

    public String currentServerName() {
        return currentServerName;
    }

    public void setCurrentServerName(String serverName) {
        if (serverName != null && !serverName.isBlank()) {
            this.currentServerName = serverName;
        }
    }

    public byte acceptedCaps() {
        return acceptedCaps;
    }

    public void setAcceptedCaps(byte acceptedCaps) {
        this.acceptedCaps = acceptedCaps;
    }

    public NetOptCodecConfig.SessionCacheConfig negotiatedSessionCache() {
        return negotiatedSessionCache;
    }

    public void setNegotiatedSessionCache(NetOptCodecConfig.SessionCacheConfig negotiatedSessionCache) {
        this.negotiatedSessionCache = negotiatedSessionCache != null
                ? negotiatedSessionCache
                : NetOptCodecConfig.SessionCacheConfig.DISABLED;
    }

    public NegotiationSnapshot negotiationSnapshot() {
        return negotiationSnapshot;
    }

    public void setNegotiationSnapshot(NegotiationSnapshot negotiationSnapshot) {
        this.negotiationSnapshot = negotiationSnapshot;
    }

    public NetOptBatchZstdEncoder activeEncoder() {
        return activeEncoder;
    }

    public void setActiveEncoder(NetOptBatchZstdEncoder activeEncoder) {
        this.activeEncoder = activeEncoder;
    }

    public Channel clientChannel() {
        return clientChannel;
    }

    public void setClientChannel(Channel clientChannel) {
        this.clientChannel = clientChannel;
    }

    public Channel backendChannel() {
        return backendChannel;
    }

    public void setBackendChannel(Channel backendChannel) {
        this.backendChannel = backendChannel;
    }

    public boolean isProbeAttached() {
        return probeAttached;
    }

    public void setProbeAttached(boolean probeAttached) {
        this.probeAttached = probeAttached;
    }

    public void beginNegotiation(CompletableFuture<Void> future) {
        this.negotiationFuture = future;
    }

    public void setTimeoutTask(ScheduledFuture<?> timeoutTask) {
        setTimeoutCanceller(timeoutTask != null ? () -> timeoutTask.cancel(false) : null);
    }

    public void setTimeoutCanceller(Runnable canceller) {
        Runnable prev = this.timeoutCanceller;
        this.timeoutCanceller = canceller;
        if (prev != null) {
            try {
                prev.run();
            } catch (Throwable ignored) {
            }
        }
    }

    public void cancelTimeout() {
        Runnable prev = this.timeoutCanceller;
        this.timeoutCanceller = null;
        if (prev != null) {
            try {
                prev.run();
            } catch (Throwable ignored) {
            }
        }
    }

    public void completeNegotiation() {
        cancelTimeout();
        CompletableFuture<Void> f = this.negotiationFuture;
        this.negotiationFuture = null;
        if (f != null && !f.isDone()) {
            f.complete(null);
        }
    }

    public void close() {
        state.set(State.DISCONNECTED);
        completeNegotiation();
        this.negotiationSnapshot = null;
        this.negotiatedSessionCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        this.activeEncoder = null;
        this.backendChannel = null;
        this.clientChannel = null;
    }
}
