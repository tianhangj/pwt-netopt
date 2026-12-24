package pwt.netopt.fabric.server;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import net.minecraft.network.Connection;
import net.minecraft.network.HandlerNames;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.chat.Component;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.common.ClientboundCustomPayloadPacket;
import net.minecraft.network.protocol.common.ClientboundDisconnectPacket;
import net.minecraft.network.protocol.common.ClientboundKeepAlivePacket;
import net.minecraft.network.protocol.common.ClientboundPingPacket;
import net.minecraft.network.protocol.configuration.ClientboundFinishConfigurationPacket;
import net.minecraft.network.protocol.game.ClientboundBlockChangedAckPacket;
import net.minecraft.network.protocol.game.ClientboundBlockEntityDataPacket;
import net.minecraft.network.protocol.game.ClientboundBlockEventPacket;
import net.minecraft.network.protocol.game.ClientboundBlockUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundBundleDelimiterPacket;
import net.minecraft.network.protocol.game.ClientboundBundlePacket;
import net.minecraft.network.protocol.game.ClientboundContainerSetContentPacket;
import net.minecraft.network.protocol.game.ClientboundContainerSetSlotPacket;
import net.minecraft.network.protocol.game.ClientboundForgetLevelChunkPacket;
import net.minecraft.network.protocol.game.ClientboundLevelChunkWithLightPacket;
import net.minecraft.network.protocol.game.ClientboundLevelEventPacket;
import net.minecraft.network.protocol.game.ClientboundLevelParticlesPacket;
import net.minecraft.network.protocol.game.ClientboundLightUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundMoveEntityPacket;
import net.minecraft.network.protocol.game.ClientboundPlayerInfoUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundPlayerPositionPacket;
import net.minecraft.network.protocol.game.ClientboundRemoveEntitiesPacket;
import net.minecraft.network.protocol.game.ClientboundRotateHeadPacket;
import net.minecraft.network.protocol.game.ClientboundSectionBlocksUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundSetEntityDataPacket;
import net.minecraft.network.protocol.game.ClientboundSetEntityMotionPacket;
import net.minecraft.network.protocol.game.ClientboundSetPlayerTeamPacket;
import net.minecraft.network.protocol.game.ClientboundSetScorePacket;
import net.minecraft.network.protocol.game.ClientboundSoundPacket;
import net.minecraft.network.protocol.game.ClientboundStartConfigurationPacket;
import net.minecraft.network.protocol.ping.ClientboundPongResponsePacket;
import pwt.netopt.fabric.config.NetOptFabricConfig;

/**
 * 出站包线程安全分级与优先级判定器。
 * <ul>
 *   <li><b>A 类（直接异步）</b>：已确认不可变的值对象包，延迟至 EventLoop 线程序列化；</li>
 *   <li><b>B 类（主线程预编码）</b>：含可变引用的包（ItemStack、CompoundTag、EntityData 等）及未知包，主线程编码进 Pooled Direct ByteBuf 后入队；</li>
 *   <li><b>C 类（第三方 CustomPayload）</b>：默认 B 类主线程预编码；配置白名单命中则升级为 A 类；</li>
 *   <li><b>D 类（协议屏障）</b>：Start/FinishConfiguration、Disconnect、BundleDelimiter，强制先完成前序 Drain，严禁越序。</li>
 * </ul>
 */
public final class PacketClassifier {
    public enum SendClass {
        CLASS_A_ASYNC,
        CLASS_B_PREENCODE,
        CLASS_D_BARRIER
    }

    private PacketClassifier() {
    }

    public static SendClass classify(Packet<?> packet, NetOptFabricConfig config) {
        if (isBarrier(packet)) {
            return SendClass.CLASS_D_BARRIER;
        }
        if (packet instanceof ClientboundCustomPayloadPacket custom) {
            String channelId = custom.payload().type().id().toString();
            return config.isImmutableCustomPayload(channelId)
                    ? SendClass.CLASS_A_ASYNC
                    : SendClass.CLASS_B_PREENCODE;
        }
        if (isKnownMutable(packet)) {
            return SendClass.CLASS_B_PREENCODE;
        }
        if (isKnownImmutable(packet)) {
            return SendClass.CLASS_A_ASYNC;
        }
        // 未在不可变白名单内的包一律保守走主线程预编码，保证线程安全红线
        return SendClass.CLASS_B_PREENCODE;
    }

    public static boolean isBarrier(Packet<?> packet) {
        return packet.isTerminal()
                || packet instanceof ClientboundStartConfigurationPacket
                || packet instanceof ClientboundFinishConfigurationPacket
                || packet instanceof ClientboundDisconnectPacket
                || packet instanceof ClientboundBundleDelimiterPacket
                || packet instanceof ClientboundBundlePacket;
    }

    public static boolean isPriorityP0(Packet<?> packet) {
        return packet.isTerminal()
                || packet instanceof ClientboundKeepAlivePacket
                || packet instanceof ClientboundPongResponsePacket
                || packet instanceof ClientboundBlockChangedAckPacket
                || packet instanceof ClientboundPlayerPositionPacket
                || packet instanceof ClientboundContainerSetSlotPacket
                || packet instanceof ClientboundDisconnectPacket
                || packet instanceof ClientboundStartConfigurationPacket
                || packet instanceof ClientboundFinishConfigurationPacket
                || packet instanceof ClientboundPingPacket;
    }

    public static boolean isLowPriorityDroppable(Packet<?> packet) {
        return packet instanceof ClientboundLevelParticlesPacket
                || packet instanceof ClientboundSoundPacket
                || packet instanceof ClientboundSetEntityMotionPacket;
    }

    public static boolean isKnownImmutable(Packet<?> packet) {
        return packet instanceof ClientboundSetEntityMotionPacket
                || packet instanceof ClientboundMoveEntityPacket
                || packet instanceof ClientboundRotateHeadPacket
                || packet instanceof ClientboundSectionBlocksUpdatePacket
                || packet instanceof ClientboundBlockUpdatePacket
                || packet instanceof ClientboundBlockEventPacket
                || packet instanceof ClientboundLevelEventPacket
                || packet instanceof ClientboundRemoveEntitiesPacket
                || packet instanceof ClientboundForgetLevelChunkPacket
                || packet instanceof ClientboundSetScorePacket
                || packet instanceof ClientboundSetPlayerTeamPacket
                || packet instanceof ClientboundPlayerInfoUpdatePacket
                || packet instanceof ClientboundLevelChunkWithLightPacket
                || packet instanceof ClientboundLightUpdatePacket
                || packet instanceof ClientboundKeepAlivePacket
                || packet instanceof ClientboundPongResponsePacket
                || packet instanceof ClientboundBlockChangedAckPacket
                || packet instanceof ClientboundPlayerPositionPacket
                || packet instanceof ClientboundPingPacket;
    }

    public static boolean isKnownMutable(Packet<?> packet) {
        return packet instanceof ClientboundContainerSetSlotPacket
                || packet instanceof ClientboundContainerSetContentPacket
                || packet instanceof ClientboundBlockEntityDataPacket
                || packet instanceof ClientboundSetEntityDataPacket;
    }

    /**
     * 估算未预编码对象包（A 类 / D 类）的内存与待写字节开销，避免区块等大对象包以 0 B 逃逸背压计数。
     */
    public static int estimatePacketBytes(Packet<?> packet) {
        if (packet instanceof ClientboundLevelChunkWithLightPacket chunk) {
            try {
                return Math.max(4096, chunk.getChunkData().getReadBuffer().readableBytes() + 4096);
            } catch (Throwable ignored) {
                return 32768;
            }
        }
        if (packet instanceof ClientboundLightUpdatePacket) {
            return 4096;
        }
        if (packet instanceof ClientboundSectionBlocksUpdatePacket) {
            return 512;
        }
        if (packet instanceof ClientboundBundlePacket) {
            return 1024;
        }
        return 64;
    }

    /**
     * 主线程预编码结果：显式区分成功缓冲区与失败异常，严禁将预编码失败的可变包回退投递至异步线程。
     */
    public record PreEncodeResult(ByteBuf encoded, Throwable error) {
        public boolean isSuccess() {
            return encoded != null && error == null;
        }
    }

    /**
     * 在主线程将可变包或第三方 CustomPayload 预编码为不可变的 Pooled Direct {@link ByteBuf}。
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static PreEncodeResult preEncodeOnMainThreadDetailed(Channel channel, ProtocolInfo<?> protocolInfo, Packet<?> packet) {
        if (channel == null || protocolInfo == null) {
            return new PreEncodeResult(null, new IllegalStateException("Channel or outbound ProtocolInfo is not ready"));
        }
        ByteBuf buf = channel.alloc().directBuffer(128);
        try {
            StreamCodec codec = protocolInfo.codec();
            codec.encode(buf, packet);
            return new PreEncodeResult(buf, null);
        } catch (Throwable t) {
            buf.release();
            return new PreEncodeResult(null, t);
        }
    }

    /**
     * 保留兼容签名。
     */
    public static ByteBuf preEncodeOnMainThread(Channel channel, ProtocolInfo<?> protocolInfo, Packet<?> packet) {
        return preEncodeOnMainThreadDetailed(channel, protocolInfo, packet).encoded();
    }
}
