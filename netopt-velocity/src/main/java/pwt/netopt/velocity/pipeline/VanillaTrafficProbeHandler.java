package pwt.netopt.velocity.pipeline;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.util.function.Supplier;

/**
 * 原版回退（VANILLA）玩家的只读流量探针。
 * 挂载在原版 {@code compression} 层外侧（统计实际公网 wire 字节与包数）和/或内侧（通过构造函数区分）。
 */
public final class VanillaTrafficProbeHandler extends ChannelDuplexHandler {
    private final TrafficAggregator aggregator;
    private final Supplier<String> serverNameSupplier;
    private final String playerUuid;
    private final String playerName;
    private final boolean wireSide;

    public VanillaTrafficProbeHandler(TrafficAggregator aggregator,
                                      Supplier<String> serverNameSupplier,
                                      String playerUuid,
                                      String playerName,
                                      boolean wireSide) {
        this.aggregator = aggregator;
        this.serverNameSupplier = serverNameSupplier;
        this.playerUuid = playerUuid;
        this.playerName = playerName;
        this.wireSide = wireSide;
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof ByteBuf buf && buf.isReadable()) {
            int bytes = buf.readableBytes();
            if (wireSide) {
                aggregator.recordS2c(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", 0, bytes, 1, 1);
            } else {
                aggregator.recordS2c(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", bytes, 0, 0, 0);
            }
        }
        super.write(ctx, msg, promise);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (msg instanceof ByteBuf buf && buf.isReadable()) {
            int bytes = buf.readableBytes();
            if (wireSide) {
                aggregator.recordC2s(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", 0, bytes, 1);
            } else {
                aggregator.recordC2s(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", bytes, 0, 0);
            }
        }
        super.channelRead(ctx, msg);
    }
}
