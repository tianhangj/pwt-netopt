package pwt.netopt.velocity.pipeline;

import com.velocitypowered.api.proxy.Player;
import io.netty.channel.Channel;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;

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

    private final Player player;
    private final UUID uuid;
    private final String username;
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);
    private volatile String currentServerName = "unknown";
    private volatile byte acceptedCaps;
    private volatile NetOptBatchZstdEncoder activeEncoder;
    private volatile Channel clientChannel;
    private volatile Channel backendChannel;
    private volatile CompletableFuture<Void> negotiationFuture;
    private volatile ScheduledFuture<?> timeoutTask;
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
        ScheduledFuture<?> prev = this.timeoutTask;
        this.timeoutTask = timeoutTask;
        if (prev != null) {
            prev.cancel(false);
        }
    }

    public void cancelTimeout() {
        ScheduledFuture<?> prev = this.timeoutTask;
        this.timeoutTask = null;
        if (prev != null) {
            prev.cancel(false);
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
        this.activeEncoder = null;
        this.backendChannel = null;
        this.clientChannel = null;
    }
}
