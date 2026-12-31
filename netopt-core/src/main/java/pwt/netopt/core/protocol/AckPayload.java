package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

/**
 * {@code pwt_netopt:ack_v1} (C2S) 协商应答载荷：
 * <pre>
 * v1 基础前缀：VarInt protoVer + byte acceptedCaps
 * v2 可选尾部（仅当 (acceptedCaps & CAP_SESSION_CACHE) != 0 且客户端显式上报上限时追加）：
 *   VarInt maxSlots + VarInt maxCacheBytes
 * </pre>
 * 当 {@code maxSlots == 0} 或 {@code maxCacheBytes == 0} 时表示客户端接受服务端下发的对应默认值。
 */
public record AckPayload(
        int protocolVersion,
        byte acceptedCaps,
        int maxSlots,
        int maxCacheBytes
) {
    public AckPayload(int protocolVersion, byte acceptedCaps) {
        this(protocolVersion, acceptedCaps, 0, 0);
    }

    public AckPayload {
        if ((acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
            maxSlots = 0;
            maxCacheBytes = 0;
        } else {
            if (maxSlots < 0 || maxSlots > NetOptConstants.MAX_CACHE_SLOTS) {
                throw new IllegalArgumentException("Invalid AckPayload maxSlots: " + maxSlots);
            }
            if (maxCacheBytes < 0 || maxCacheBytes > NetOptConstants.MAX_CACHE_BYTES) {
                throw new IllegalArgumentException("Invalid AckPayload maxCacheBytes: " + maxCacheBytes);
            }
        }
    }

    public boolean supportsZstd() {
        return (acceptedCaps & NetOptConstants.CAP_ZSTD_STREAM) != 0;
    }

    public boolean supportsBatch() {
        return (acceptedCaps & NetOptConstants.CAP_BATCH_FRAME) != 0;
    }

    public boolean supportsSessionCache() {
        return (acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0;
    }

    public boolean supportsLargeSplit() {
        return (acceptedCaps & NetOptConstants.CAP_LARGE_SPLIT) != 0;
    }

    public boolean supportsCdcCache() {
        return (acceptedCaps & NetOptConstants.CAP_CDC_CACHE) != 0 && supportsLargeSplit() && supportsSessionCache();
    }

    public boolean supportsExtParams() {
        return (acceptedCaps & NetOptConstants.CAP_EXT_PARAMS) != 0;
    }

    public boolean hasExplicitCacheLimits() {
        return supportsSessionCache() && (maxSlots > 0 || maxCacheBytes > 0);
    }

    public void encode(ByteBuf out) {
        VarIntCodec.write(out, protocolVersion);
        out.writeByte(acceptedCaps);
        if ((acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0 && (maxSlots > 0 || maxCacheBytes > 0)) {
            VarIntCodec.write(out, maxSlots);
            VarIntCodec.write(out, maxCacheBytes);
        }
    }

    public static AckPayload decode(ByteBuf in) {
        int protoVer = VarIntCodec.read(in);
        if (!in.isReadable()) {
            throw new IllegalArgumentException("Truncated AckPayload");
        }
        byte acceptedCaps = in.readByte();
        int maxSlots = 0;
        int maxCacheBytes = 0;
        if ((acceptedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0 && in.isReadable()) {
            maxSlots = VarIntCodec.read(in);
            if (!in.isReadable()) {
                throw new IllegalArgumentException("Truncated AckPayload cache limits");
            }
            maxCacheBytes = VarIntCodec.read(in);
        }
        return new AckPayload(protoVer, acceptedCaps, maxSlots, maxCacheBytes);
    }

    public byte[] toBytes() {
        ByteBuf buf = Unpooled.buffer(16);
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
