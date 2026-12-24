package pwt.netopt.velocity.pipeline;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import pwt.netopt.core.protocol.VarIntCodec;
import pwt.netopt.velocity.stats.TrafficAggregator;

import java.util.function.Supplier;

/**
 * 原版回退（VANILLA）玩家的只读流量探针。
 * <p>
 * 出入站分别独立挂载，严格区分压缩前（raw，不含帧长头）与压缩/成帧后（wire，含帧长 VarInt 头），
 * 使其统计口径与 {@code NetOptBatchZstdEncoder} / {@code NetOptFrameDecoder} 完全一致。
 */
public final class VanillaTrafficProbeHandler extends ChannelDuplexHandler {
    public enum Role {
        /** 挂载在 compression-encoder / frame-encoder 与 minecraft-encoder 之间，统计 S2C 原始字节与包数/帧数。 */
        S2C_RAW,
        /** 挂载在 compression-encoder / frame-encoder 外侧（靠近 socket/cipher），统计 S2C 实际线上传输字节（含帧长头）。 */
        S2C_WIRE,
        /** 挂载在 frame-decoder 之后、compression-decoder 之前，统计 C2S 线上字节（补齐被 frame-decoder 剥离的 VarInt 帧长）与包数。 */
        C2S_WIRE,
        /** 挂载在 compression-decoder 之后、minecraft-decoder 之前，统计 C2S 解压后原始字节。 */
        C2S_RAW,
        /** 未启用原版压缩时挂载在 frame-decoder 之后，一次统计 C2S 原始字节、含帧长头线上字节与包数。 */
        C2S_UNCOMPRESSED
    }

    private final TrafficAggregator aggregator;
    private final Supplier<String> serverNameSupplier;
    private final String playerUuid;
    private final String playerName;
    private final Role role;

    public VanillaTrafficProbeHandler(TrafficAggregator aggregator,
                                      Supplier<String> serverNameSupplier,
                                      String playerUuid,
                                      String playerName,
                                      Role role) {
        this.aggregator = aggregator;
        this.serverNameSupplier = serverNameSupplier;
        this.playerUuid = playerUuid;
        this.playerName = playerName;
        this.role = role;
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof ByteBuf buf && buf.isReadable()) {
            int bytes = buf.readableBytes();
            if (role == Role.S2C_RAW) {
                aggregator.recordS2c(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", bytes, 0, 1, 1);
            } else if (role == Role.S2C_WIRE) {
                aggregator.recordS2c(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", 0, bytes, 0, 0);
            }
        }
        super.write(ctx, msg, promise);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (msg instanceof ByteBuf buf && buf.isReadable()) {
            int bytes = buf.readableBytes();
            if (role == Role.C2S_WIRE) {
                long wireBytes = (long) VarIntCodec.encodedSize(bytes) + bytes;
                aggregator.recordC2s(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", 0, wireBytes, 1);
            } else if (role == Role.C2S_RAW) {
                aggregator.recordC2s(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", bytes, 0, 0);
            } else if (role == Role.C2S_UNCOMPRESSED) {
                long wireBytes = (long) VarIntCodec.encodedSize(bytes) + bytes;
                aggregator.recordC2s(serverNameSupplier.get(), playerUuid, playerName, "VANILLA", bytes, wireBytes, 1);
            }
        }
        super.channelRead(ctx, msg);
    }
}
