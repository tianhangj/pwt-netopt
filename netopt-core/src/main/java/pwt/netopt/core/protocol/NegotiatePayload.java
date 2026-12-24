package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

/**
 * {@code pwt_netopt:negotiate_v1} (S2C) 协商载荷：
 * {@code VarInt protoVer + byte caps + byte windowLog + VarInt maxBatchBytes}
 */
public record NegotiatePayload(
        int protocolVersion,
        byte caps,
        byte windowLog,
        int maxBatchBytes
) {
    public static NegotiatePayload createDefault(boolean zstdEnabled, int maxBatchBytes) {
        return create(zstdEnabled, NetOptConstants.DEFAULT_WINDOW_LOG, maxBatchBytes);
    }

    public static NegotiatePayload create(boolean zstdEnabled, int windowLog, int maxBatchBytes) {
        byte caps = zstdEnabled ? NetOptConstants.CAP_ALL : NetOptConstants.CAP_BATCH_FRAME;
        byte safeWindowLog = (byte) Math.max(
                NetOptConstants.MIN_WINDOW_LOG,
                Math.min(NetOptConstants.MAX_WINDOW_LOG, windowLog)
        );
        int safeMaxBatch = Math.max(1024, Math.min(NetOptConstants.DEFAULT_MAX_FRAME_BYTES, maxBatchBytes));
        return new NegotiatePayload(
                NetOptConstants.PROTOCOL_VERSION,
                caps,
                safeWindowLog,
                safeMaxBatch
        );
    }

    public boolean supportsZstd() {
        return (caps & NetOptConstants.CAP_ZSTD_STREAM) != 0;
    }

    public boolean supportsBatch() {
        return (caps & NetOptConstants.CAP_BATCH_FRAME) != 0;
    }

    public void encode(ByteBuf out) {
        VarIntCodec.write(out, protocolVersion);
        out.writeByte(caps);
        out.writeByte(windowLog);
        VarIntCodec.write(out, maxBatchBytes);
    }

    public static NegotiatePayload decode(ByteBuf in) {
        int protoVer = VarIntCodec.read(in);
        if (in.readableBytes() < 2) {
            throw new IllegalArgumentException("Truncated NegotiatePayload");
        }
        byte caps = in.readByte();
        byte windowLog = in.readByte();
        int maxBatchBytes = VarIntCodec.read(in);
        if (windowLog < NetOptConstants.MIN_WINDOW_LOG || windowLog > NetOptConstants.MAX_WINDOW_LOG) {
            throw new IllegalArgumentException("Invalid windowLog: " + windowLog);
        }
        if (maxBatchBytes < 1024 || maxBatchBytes > NetOptConstants.DEFAULT_MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("Invalid maxBatchBytes: " + maxBatchBytes);
        }
        return new NegotiatePayload(protoVer, caps, windowLog, maxBatchBytes);
    }

    public byte[] toBytes() {
        ByteBuf buf = Unpooled.buffer(12);
        try {
            encode(buf);
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
        }
    }

    public static NegotiatePayload fromBytes(byte[] bytes) {
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            return decode(buf);
        } finally {
            buf.release();
        }
    }
}
