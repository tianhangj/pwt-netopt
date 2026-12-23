package pwt.netopt.fabric.mixin;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import net.minecraft.network.Connection;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
import org.spongepowered.asm.mixin.Final;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.Shadow;
import org.spongepowered.asm.mixin.Unique;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;
import pwt.netopt.fabric.NetOptFabricMod;
import pwt.netopt.fabric.config.NetOptFabricConfig;
import pwt.netopt.fabric.network.ConnectionDuck;
import pwt.netopt.fabric.server.AsyncSendQueue;

/**
 * 极简 {@link Connection} Mixin（兼容 26.1.2 / 26.2 / 26.3）：
 * <ul>
 *   <li>客户端侧仅提供 {@code getChannel()} 访问（无侵入，零行为修改直至收到 {@code switch_v1}）；</li>
 *   <li>服务端 {@code BEHIND_VELOCITY} 模式拦截 {@code setupCompression} 强制免压（等效 -1）；</li>
 *   <li>服务端出站挂载 Per-Connection 无锁 {@link AsyncSendQueue}，消除主线程发包阻塞与 GC 压力。</li>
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
    public abstract boolean isMemoryConnection();

    @Shadow
    protected abstract void doSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush);

    @Unique
    private volatile ProtocolInfo<?> netopt$outboundProtocol;

    @Unique
    private volatile AsyncSendQueue netopt$asyncQueue;

    @Unique
    private volatile boolean netopt$active;

    @Unique
    private volatile boolean netopt$bypassQueue;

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
        this.netopt$bypassQueue = true;
        try {
            this.doSendPacket(packet, listener, flush);
        } finally {
            this.netopt$bypassQueue = false;
        }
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
    public void netopt$markNetOptActive() {
        this.netopt$active = true;
    }

    @Override
    public boolean netopt$isNetOptActive() {
        return this.netopt$active;
    }

    @Inject(method = "setupOutboundProtocol", at = @At("HEAD"))
    private void netopt$captureOutboundProtocol(ProtocolInfo<?> protocolInfo, CallbackInfo ci) {
        AsyncSendQueue q = this.netopt$asyncQueue;
        if (q != null) {
            q.enqueueProtocolFence();
        }
        this.netopt$outboundProtocol = protocolInfo;
    }

    @Inject(method = "setupCompression", at = @At("HEAD"), cancellable = true)
    private void netopt$disableCompressionBehindVelocity(int threshold, boolean validateDecompressed, CallbackInfo ci) {
        // 仅服务端接收端为 SERVERBOUND 时应用 BEHIND_VELOCITY 强制免压
        if (this.receiving == PacketFlow.SERVERBOUND && !this.isMemoryConnection()) {
            NetOptFabricConfig cfg = NetOptFabricMod.getConfig();
            if (cfg != null && cfg.isBehindVelocity()) {
                ci.cancel();
            }
        }
    }

    @Inject(
            method = "send(Lnet/minecraft/network/protocol/Packet;Lio/netty/channel/ChannelFutureListener;Z)V",
            at = @At("HEAD"),
            cancellable = true
    )
    private void netopt$enqueueAsyncSend(Packet<?> packet, ChannelFutureListener listener, boolean flush, CallbackInfo ci) {
        if (this.netopt$bypassQueue || this.receiving != PacketFlow.SERVERBOUND || this.isMemoryConnection()) {
            return;
        }
        NetOptFabricConfig cfg = NetOptFabricMod.getConfig();
        if (cfg == null || !cfg.asyncSendEnabled()) {
            return;
        }
        Channel ch = this.channel;
        if (ch == null || !ch.isActive()) {
            return;
        }
        if (netopt$getOrCreateAsyncQueue().enqueue(packet, listener, flush)) {
            ci.cancel();
        }
    }

    @Inject(method = "channelInactive", at = @At("HEAD"))
    private void netopt$cleanupQueue(ChannelHandlerContext ctx, CallbackInfo ci) {
        AsyncSendQueue q = this.netopt$asyncQueue;
        if (q != null) {
            this.netopt$asyncQueue = null;
            NetOptFabricMod.unregisterQueue(q);
            q.close();
        }
    }
}
