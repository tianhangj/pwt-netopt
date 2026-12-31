package pwt.netopt.fabric.mixin;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.ReferenceCountUtil;
import net.minecraft.network.Connection;
import net.minecraft.network.ConnectionProtocol;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
import net.minecraft.network.protocol.login.ClientboundLoginCompressionPacket;
import org.spongepowered.asm.mixin.Final;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.Shadow;
import org.spongepowered.asm.mixin.Unique;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.fabric.NetOptFabricMod;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.server.AsyncSendQueue;
import pwt.netopt.fabric.server.FlushConsolidator;

import java.nio.channels.ClosedChannelException;
import java.util.Locale;
import java.util.Queue;
import java.util.function.Consumer;

/**
 * 极简 {@link Connection} Mixin（兼容 26.1.2 / 26.2 / 26.3）：
 * <ul>
 *   <li>客户端侧仅提供 {@code getChannel()} 访问（无侵入，零行为修改直至收到 {@code switch_v1}）；</li>
 *   <li>服务端 {@code BEHIND_VELOCITY} 模式统一抑制压缩通告与本地压缩安装，保持双端一致免压；</li>
 *   <li>服务端仅在稳定 {@code PLAY} 阶段按 {@code send-mode} 启用 {@link FlushConsolidator}（默认，零乱序）
 *       或 {@link AsyncSendQueue}（对照），并集成单 Tick {@code BroadcastSerializationCache}。</li>
 * </ul>
 */
@Mixin(Connection.class)
public abstract class ConnectionMixin implements ConnectionDuck {
    @Shadow
    private Channel channel;

    @Shadow
    @Final
    private PacketFlow receiving;

    @Shadow
    private int sentPackets;

    @Shadow
    public abstract boolean isMemoryConnection();

    @Shadow
    public abstract boolean isConnected();

    @Shadow
    @Final
    private Queue<Consumer<Connection>> pendingActions;

    @Shadow
    protected abstract void flushQueue();

    @Shadow
    protected abstract void doSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush);

    @Unique
    private volatile ProtocolInfo<?> netopt$outboundProtocol;

    @Unique
    private volatile boolean netopt$playOutbound;

    @Unique
    private volatile boolean netopt$protocolSwitching;

    @Unique
    private volatile AsyncSendQueue netopt$asyncQueue;

    @Unique
    private volatile FlushConsolidator netopt$flushConsolidator;

    @Unique
    private volatile boolean netopt$active;

    @Unique
    private volatile int netopt$translatorCheckState; // 0 = unchecked, 1 = no translator, 2 = translator present

    @Override
    public Channel netopt$getChannel() {
        return this.channel;
    }

    @Override
    public ProtocolInfo<?> netopt$getOutboundProtocol() {
        return this.netopt$outboundProtocol;
    }

    @Override
    public void netopt$directDoSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush) {
        // 原版 doSendPacket 直接向 Netty Channel 写出，不会重入 Connection.send(...)，严禁引入跨线程共享旁路位
        this.doSendPacket(packet, listener, flush);
    }

    @Override
    public AsyncSendQueue netopt$getOrCreateAsyncQueue() {
        AsyncSendQueue q = this.netopt$asyncQueue;
        if (q == null) {
            synchronized (this) {
                q = this.netopt$asyncQueue;
                if (q == null) {
                    Connection self = (Connection) (Object) this;
                    q = new AsyncSendQueue(self, this, NetOptFabricMod.getConfig());
                    this.netopt$asyncQueue = q;
                    NetOptFabricMod.registerQueue(q);
                }
            }
        }
        return q;
    }

    @Override
    public AsyncSendQueue netopt$getAsyncQueue() {
        return this.netopt$asyncQueue;
    }

    @Override
    public FlushConsolidator netopt$getOrCreateFlushConsolidator() {
        FlushConsolidator fc = this.netopt$flushConsolidator;
        if (fc == null) {
            synchronized (this) {
                fc = this.netopt$flushConsolidator;
                if (fc == null) {
                    fc = new FlushConsolidator(this, NetOptFabricMod.getConfig());
                    this.netopt$flushConsolidator = fc;
                }
            }
        }
        return fc;
    }

    @Override
    public FlushConsolidator netopt$getFlushConsolidator() {
        return this.netopt$flushConsolidator;
    }

    @Override
    public void netopt$markNetOptActive() {
        this.netopt$active = true;
    }

    @Override
    public boolean netopt$isNetOptActive() {
        return this.netopt$active;
    }

    @Inject(method = "setupOutboundProtocol", at = @At("HEAD"))
    private void netopt$beforeOutboundProtocolChange(ProtocolInfo<?> protocolInfo, CallbackInfo ci) {
        // 切换出站协议前先退出 PLAY 优化入口，清理待刷标记并确保旧阶段无残留未刷包
        this.netopt$playOutbound = false;
        this.netopt$protocolSwitching = true;
        this.netopt$translatorCheckState = 0;
        this.netopt$outboundProtocol = protocolInfo;
        netopt$setEncoderImmediateFlush(true);
        FlushConsolidator fc = this.netopt$flushConsolidator;
        if (fc != null) {
            fc.flushBeforeProtocolSwitch(this.channel);
        }
        AsyncSendQueue q = this.netopt$asyncQueue;
        if (q != null) {
            q.drainBeforeProtocolSwitch(this.channel);
        }
    }

    @Inject(method = "setupOutboundProtocol", at = @At("RETURN"))
    private void netopt$afterOutboundProtocolChange(ProtocolInfo<?> protocolInfo, CallbackInfo ci) {
        this.netopt$outboundProtocol = protocolInfo;
        this.netopt$translatorCheckState = 0;
        this.netopt$protocolSwitching = false;
        boolean enteringPlay = protocolInfo != null && protocolInfo.id() == ConnectionProtocol.PLAY;
        this.netopt$playOutbound = enteringPlay;
        if (enteringPlay) {
            netopt$setEncoderImmediateFlush(false);
        }
    }

    @Unique
    private void netopt$setEncoderImmediateFlush(boolean immediate) {
        Channel ch = this.channel;
        if (ch == null || !ch.isActive()) {
            return;
        }
        var handler = ch.pipeline().get(NetOptConstants.HANDLER_FRAME_ENCODER);
        if (handler instanceof NetOptBatchZstdEncoder encoder) {
            encoder.setImmediateFlushMode(immediate);
        }
    }

    @Inject(method = "setupCompression", at = @At("HEAD"), cancellable = true)
    private void netopt$disableCompressionBehindVelocity(int threshold, boolean validateDecompressed, CallbackInfo ci) {
        // 仅在启用 BEHIND_VELOCITY 且关闭后端压缩时忽略非负压缩阈值安装，与 ClientboundLoginCompressionPacket 拦截保持双端一致
        if (threshold >= 0 && this.receiving == PacketFlow.SERVERBOUND && !this.isMemoryConnection()) {
            NetOptFabricConfig cfg = NetOptFabricMod.getConfig();
            if (cfg != null && cfg.isBehindVelocity() && cfg.disableBackendCompression()) {
                ci.cancel();
            }
        }
    }

    @Inject(
            method = "send(Lnet/minecraft/network/protocol/Packet;Lio/netty/channel/ChannelFutureListener;Z)V",
            at = @At("HEAD"),
            cancellable = true
    )
    private void netopt$interceptServerSend(Packet<?> packet, ChannelFutureListener listener, boolean flush, CallbackInfo ci) {
        if (this.receiving != PacketFlow.SERVERBOUND || this.isMemoryConnection()) {
            return;
        }
        NetOptFabricConfig cfg = NetOptFabricMod.getConfig();
        if (cfg == null) {
            return;
        }
        // P0-3：BEHIND_VELOCITY 免压模式下同时拦截压缩通告包，确保 Velocity 与后端双端均不启用压缩
        if (packet instanceof ClientboundLoginCompressionPacket
                && cfg.isBehindVelocity()
                && cfg.disableBackendCompression()) {
            ci.cancel();
            return;
        }

        // 1. ASYNC_QUEUE 模式（或旧队列仍有残留包）：保持单一保序入口
        AsyncSendQueue existingQueue = this.netopt$asyncQueue;
        boolean hasPendingAsync = existingQueue != null && !existingQueue.isEmpty();
        if (hasPendingAsync || (cfg.sendMode() == NetOptFabricConfig.SendMode.ASYNC_QUEUE && this.netopt$playOutbound)) {
            Channel ch = this.channel;
            if (!this.isConnected() || ch == null || !ch.isActive()) {
                return;
            }
            if (!this.pendingActions.isEmpty()) {
                this.flushQueue();
            }
            AsyncSendQueue queue = existingQueue != null ? existingQueue : netopt$getOrCreateAsyncQueue();
            if (queue.enqueue(packet, listener, flush)) {
                if (packet.isTerminal()) {
                    this.netopt$playOutbound = false;
                }
                ci.cancel();
            }
            return;
        }

        // 2. 非稳定 PLAY 阶段（HANDSHAKING / STATUS / LOGIN / CONFIGURATION）或协议切换中一律走原版直通
        if (!this.netopt$playOutbound || this.netopt$protocolSwitching) {
            return;
        }

        Channel ch = this.channel;
        if (!this.isConnected() || ch == null || !ch.isActive()) {
            return;
        }

        boolean useConsolidation = cfg.sendMode() == NetOptFabricConfig.SendMode.FLUSH_CONSOLIDATION;
        boolean tryBroadcastCache = cfg.broadcastCacheEnabled()
                && cfg.sendMode() != NetOptFabricConfig.SendMode.VANILLA
                && !packet.isTerminal();
        if (!useConsolidation && !tryBroadcastCache) {
            return;
        }

        if (!this.pendingActions.isEmpty()) {
            this.flushQueue();
        }

        // 3. 广播包单 Tick 一次序列化缓存（仅主线程 + PLAY + 非 VANILLA + 无未完成协议切换 + 严格白名单 + 2-Hit 晋升）
        if (tryBroadcastCache) {
            Object shareScope = netopt$resolveBroadcastShareScope(ch);
            ByteBuf cachedDup = NetOptFabricMod.getBroadcastCache()
                    .getOrEncode(packet, ch.alloc(), this.netopt$outboundProtocol, shareScope);
            if (cachedDup != null) {
                if (useConsolidation) {
                    FlushConsolidator consolidator = netopt$getOrCreateFlushConsolidator();
                    if (consolidator.sendPreEncoded(ch, cachedDup, listener)) {
                        this.sentPackets++;
                        ci.cancel();
                        return;
                    }
                } else {
                    netopt$writePreEncodedVanilla(ch, cachedDup, listener, flush);
                    this.sentPackets++;
                    ci.cancel();
                    return;
                }
            }
        }

        // 4. FLUSH_CONSOLIDATION 模式：保留原版单一 EventLoop FIFO 路径，不绕过 PacketEncoder
        if (useConsolidation) {
            FlushConsolidator consolidator = netopt$getOrCreateFlushConsolidator();
            if (packet.isTerminal()) {
                this.netopt$playOutbound = false;
            }
            if (consolidator.sendPacket(ch, packet, listener, flush)) {
                this.sentPackets++;
                ci.cancel();
            }
        }
    }

    @Unique
    private Object netopt$resolveBroadcastShareScope(Channel ch) {
        int state = this.netopt$translatorCheckState;
        if (state == 0) {
            boolean hasTranslator = false;
            for (String name : ch.pipeline().names()) {
                String lower = name.toLowerCase(Locale.ROOT);
                if (lower.contains("via") || lower.contains("translator")) {
                    hasTranslator = true;
                    break;
                }
            }
            state = hasTranslator ? 2 : 1;
            this.netopt$translatorCheckState = state;
        }
        return state == 1 ? NetOptFabricMod.getBroadcastShareScope() : null;
    }

    @Unique
    private static void netopt$writePreEncodedVanilla(Channel channel,
                                                      ByteBuf preEncoded,
                                                      ChannelFutureListener listener,
                                                      boolean flush) {
        Runnable task = () -> {
            if (!channel.isActive()) {
                ReferenceCountUtil.release(preEncoded);
                if (listener != null) {
                    try {
                        listener.operationComplete(channel.newFailedFuture(new ClosedChannelException()));
                    } catch (Exception ignored) {
                    }
                }
                return;
            }
            ChannelHandlerContext encoderCtx = channel.pipeline().context(HandlerNames.ENCODER);
            if (encoderCtx == null || encoderCtx.isRemoved()) {
                ReferenceCountUtil.release(preEncoded);
                if (listener != null) {
                    try {
                        listener.operationComplete(channel.newFailedFuture(
                                new IllegalStateException("PacketEncoder handler missing in pipeline")));
                    } catch (Exception ignored) {
                    }
                }
                return;
            }
            if (listener != null) {
                var future = flush ? encoderCtx.writeAndFlush(preEncoded) : encoderCtx.write(preEncoded);
                future.addListener(listener);
            } else if (flush) {
                encoderCtx.writeAndFlush(preEncoded, encoderCtx.voidPromise());
            } else {
                encoderCtx.write(preEncoded, encoderCtx.voidPromise());
            }
        };
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            try {
                channel.eventLoop().execute(task);
            } catch (Throwable t) {
                ReferenceCountUtil.release(preEncoded);
                throw t;
            }
        }
    }

    @Inject(method = "flushChannel", at = @At("HEAD"), cancellable = true)
    private void netopt$flushOnFlushChannel(CallbackInfo ci) {
        AsyncSendQueue q = this.netopt$asyncQueue;
        if (q != null && !q.isEmpty()) {
            q.signalTickFlush();
        }
        FlushConsolidator fc = this.netopt$flushConsolidator;
        if (fc != null && this.netopt$playOutbound && this.isConnected()) {
            fc.requestExplicitFlush(this.channel);
            ci.cancel();
        }
    }

    @Inject(method = "channelInactive", at = @At("HEAD"))
    private void netopt$cleanupOnInactive(ChannelHandlerContext ctx, CallbackInfo ci) {
        this.netopt$playOutbound = false;
        this.netopt$protocolSwitching = false;
        this.netopt$translatorCheckState = 0;
        FlushConsolidator fc = this.netopt$flushConsolidator;
        if (fc != null) {
            this.netopt$flushConsolidator = null;
            fc.close();
        }
        AsyncSendQueue q = this.netopt$asyncQueue;
        if (q != null) {
            this.netopt$asyncQueue = null;
            NetOptFabricMod.unregisterQueue(q);
            q.close();
        }
    }
}
