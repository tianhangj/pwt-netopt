package pwt.netopt.fabric.network;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.protocol.Packet;
import pwt.netopt.fabric.server.AsyncSendQueue;
import pwt.netopt.fabric.server.FlushConsolidator;

/**
 * {@link net.minecraft.network.Connection} 的极简内部桥接接口（供 Mixin 实现）。
 */
public interface ConnectionDuck {
    Channel netopt$getChannel();

    ProtocolInfo<?> netopt$getOutboundProtocol();

    void netopt$directDoSendPacket(Packet<?> packet, ChannelFutureListener listener, boolean flush);

    AsyncSendQueue netopt$getOrCreateAsyncQueue();

    AsyncSendQueue netopt$getAsyncQueue();

    FlushConsolidator netopt$getOrCreateFlushConsolidator();

    FlushConsolidator netopt$getFlushConsolidator();

    void netopt$markNetOptActive();

    boolean netopt$isNetOptActive();
}
