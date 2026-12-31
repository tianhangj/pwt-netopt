package pwt.netopt.fabric.network;

import net.minecraft.network.FriendlyByteBuf;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.network.protocol.common.custom.CustomPacketPayload;
import net.minecraft.resources.Identifier;
import pwt.netopt.core.protocol.AckPayload;
import pwt.netopt.core.protocol.NegotiateParamsPayload;
import pwt.netopt.core.protocol.NegotiatePayload;
import pwt.netopt.core.protocol.NetOptConstants;

/**
 * {@code CONFIGURATION} 阶段握手载荷定义（共享 {@code netopt-core} 编解码逻辑）。
 */
public final class NetOptPayloads {
    public static final CustomPacketPayload.Type<NegotiateCustomPayload> NEGOTIATE_TYPE =
            new CustomPacketPayload.Type<>(Identifier.fromNamespaceAndPath(NetOptConstants.NAMESPACE, "negotiate_v1"));
    public static final CustomPacketPayload.Type<ParamsV2CustomPayload> PARAMS_V2_TYPE =
            new CustomPacketPayload.Type<>(Identifier.fromNamespaceAndPath(NetOptConstants.NAMESPACE, "params_v2"));
    public static final CustomPacketPayload.Type<AckCustomPayload> ACK_TYPE =
            new CustomPacketPayload.Type<>(Identifier.fromNamespaceAndPath(NetOptConstants.NAMESPACE, "ack_v1"));
    public static final CustomPacketPayload.Type<SwitchCustomPayload> SWITCH_TYPE =
            new CustomPacketPayload.Type<>(Identifier.fromNamespaceAndPath(NetOptConstants.NAMESPACE, "switch_v1"));
    public static final CustomPacketPayload.Type<SwitchReadyCustomPayload> SWITCH_READY_TYPE =
            new CustomPacketPayload.Type<>(Identifier.fromNamespaceAndPath(NetOptConstants.NAMESPACE, "switch_ready_v1"));

    private NetOptPayloads() {
    }

    public record NegotiateCustomPayload(NegotiatePayload payload) implements CustomPacketPayload {
        public static final StreamCodec<FriendlyByteBuf, NegotiateCustomPayload> STREAM_CODEC = StreamCodec.of(
                (buf, msg) -> msg.payload.encode(buf),
                buf -> new NegotiateCustomPayload(NegotiatePayload.decode(buf))
        );

        @Override
        public Type<? extends CustomPacketPayload> type() {
            return NEGOTIATE_TYPE;
        }
    }

    public record ParamsV2CustomPayload(NegotiateParamsPayload payload) implements CustomPacketPayload {
        public static final StreamCodec<FriendlyByteBuf, ParamsV2CustomPayload> STREAM_CODEC = StreamCodec.of(
                (buf, msg) -> msg.payload.encode(buf),
                buf -> new ParamsV2CustomPayload(NegotiateParamsPayload.decode(buf))
        );

        @Override
        public Type<? extends CustomPacketPayload> type() {
            return PARAMS_V2_TYPE;
        }
    }

    public record AckCustomPayload(AckPayload payload) implements CustomPacketPayload {
        public static final StreamCodec<FriendlyByteBuf, AckCustomPayload> STREAM_CODEC = StreamCodec.of(
                (buf, msg) -> msg.payload.encode(buf),
                buf -> new AckCustomPayload(AckPayload.decode(buf))
        );

        @Override
        public Type<? extends CustomPacketPayload> type() {
            return ACK_TYPE;
        }
    }

    public record SwitchCustomPayload() implements CustomPacketPayload {
        public static final SwitchCustomPayload INSTANCE = new SwitchCustomPayload();
        public static final StreamCodec<FriendlyByteBuf, SwitchCustomPayload> STREAM_CODEC = StreamCodec.of(
                (buf, msg) -> {},
                buf -> INSTANCE
        );

        @Override
        public Type<? extends CustomPacketPayload> type() {
            return SWITCH_TYPE;
        }
    }

    public record SwitchReadyCustomPayload() implements CustomPacketPayload {
        public static final SwitchReadyCustomPayload INSTANCE = new SwitchReadyCustomPayload();
        public static final StreamCodec<FriendlyByteBuf, SwitchReadyCustomPayload> STREAM_CODEC = StreamCodec.of(
                (buf, msg) -> {},
                buf -> INSTANCE
        );

        @Override
        public Type<? extends CustomPacketPayload> type() {
            return SWITCH_READY_TYPE;
        }
    }
}
