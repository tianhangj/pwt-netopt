package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

/**
 * {@code pwt_netopt:ack_v1} (C2S) 协商应答载荷：
 * {@code VarInt protoVer + byte acceptedCaps}
 */
public record AckPayload(int protocolVersion, byte acceptedCaps) {
    public boolean supportsZstd() {
        return (acceptedCaps & NetOptConstants.CAP_ZSTD_STREAM) != 0;
    }

    public boolean supportsBatch() {
        return (acceptedCaps & NetOptConstants.CAP_BATCH_FRAME) != 0;
    }

    public void encode(ByteBuf out) {
        VarIntCodec.write(out, protocolVersion);
        out.writeByte(acceptedCaps);
    }

    public static AckPayload decode(ByteBuf in) {
        int protoVer = VarIntCodec.read(in);
        if (!in.isReadable()) {
            throw new IllegalArgumentException("Truncated AckPayload");
        }
        byte acceptedCaps = in.readByte();
        return new AckPayload(protoVer, acceptedCaps);
    }

    public byte[] toBytes() {
        ByteBuf buf = Unpooled.buffer(6);
        try {
            encode(buf);
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
        }
    }

    public static AckPayload fromBytes(byte[] bytes) {
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            return decode(buf);
        } finally {
            buf.release();
        }
    }
}
