package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import pwt.netopt.core.codec.NetOptCodecConfig;

/**
 * {@code pwt_netopt:params_v2} (S2C) 版本化扩展参数确认载荷：
 * <pre>
 * VarInt protoVer + byte negotiatedCaps
 * [+ if (negotiatedCaps & CAP_SESSION_CACHE) != 0:
 *     VarInt maxSlots + VarInt maxCacheBytes + VarInt minEntryBytes + VarInt maxEntryBytes]
 * [+ if (negotiatedCaps & CAP_LARGE_SPLIT) != 0:
 *     byte largeWindowLog]
 * </pre>
 * <p>
 * 仅在服务端收到带 {@link NetOptConstants#CAP_EXT_PARAMS} 的 {@code ack_v1} 后紧随 {@code switch_v1} 之前下发，
 * 使首条 {@code negotiate_v1} 严格保持 6 字节 v1 线缆长度，从而同时兼容 678267f（v1）、cff4468（v2）与新版客户端。
 */
public record NegotiateParamsPayload(
        int protocolVersion,
        byte negotiatedCaps,
        NetOptCodecConfig.SessionCacheConfig sessionCache,
        byte largeWindowLog
) {
    public NegotiateParamsPayload {
        if (sessionCache == null || (negotiatedCaps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
            sessionCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        }
        if (!sessionCache.enabled()) {
            negotiatedCaps = (byte) (negotiatedCaps & ~NetOptConstants.CAP_SESSION_CACHE);
        }
        if ((negotiatedCaps & NetOptConstants.CAP_LARGE_SPLIT) == 0
                || (negotiatedCaps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
            negotiatedCaps = (byte) (negotiatedCaps & ~NetOptConstants.CAP_CDC_CACHE);
        }
        if ((negotiatedCaps & NetOptConstants.CAP_LARGE_SPLIT) == 0) {
            largeWindowLog = (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG;
        } else {
            largeWindowLog = (byte) Math.max(
                    NetOptConstants.MIN_WINDOW_LOG,
                    Math.min(NetOptConstants.MAX_WINDOW_LOG, largeWindowLog)
            );
        }
    }

    public boolean supportsSessionCache() {
        return (negotiatedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0 && sessionCache.enabled();
    }

    public boolean supportsLargeSplit() {
        return (negotiatedCaps & NetOptConstants.CAP_LARGE_SPLIT) != 0;
    }

    public boolean supportsCdcCache() {
        return (negotiatedCaps & NetOptConstants.CAP_CDC_CACHE) != 0 && supportsLargeSplit() && supportsSessionCache();
    }

    public void encode(ByteBuf out) {
        VarIntCodec.write(out, protocolVersion);
        out.writeByte(negotiatedCaps);
        if ((negotiatedCaps & NetOptConstants.CAP_SESSION_CACHE) != 0 && sessionCache.enabled()) {
            VarIntCodec.write(out, sessionCache.maxSlots());
            VarIntCodec.write(out, sessionCache.maxCacheBytes());
            VarIntCodec.write(out, sessionCache.minEntryBytes());
            VarIntCodec.write(out, sessionCache.maxEntryBytes());
        }
        if ((negotiatedCaps & NetOptConstants.CAP_LARGE_SPLIT) != 0) {
            out.writeByte(largeWindowLog);
        }
    }

    public static NegotiateParamsPayload decode(ByteBuf in) {
        int protoVer = VarIntCodec.read(in);
        if (!in.isReadable()) {
            throw new IllegalArgumentException("Truncated NegotiateParamsPayload");
        }
        byte caps = in.readByte();

        NetOptCodecConfig.SessionCacheConfig cacheCfg = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        if ((caps & NetOptConstants.CAP_SESSION_CACHE) != 0) {
            int maxSlots = readRequiredVarInt(in, "maxSlots");
            int maxCacheBytes = readRequiredVarInt(in, "maxCacheBytes");
            int minEntryBytes = readRequiredVarInt(in, "minEntryBytes");
            int maxEntryBytes = readRequiredVarInt(in, "maxEntryBytes");
            cacheCfg = new NetOptCodecConfig.SessionCacheConfig(
                    true, maxSlots, maxCacheBytes, minEntryBytes, maxEntryBytes);
        }

        byte largeWindowLog = (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG;
        if ((caps & NetOptConstants.CAP_LARGE_SPLIT) != 0) {
            if (!in.isReadable()) {
                throw new IllegalArgumentException("Truncated NegotiateParamsPayload largeWindowLog");
            }
            largeWindowLog = in.readByte();
            if (largeWindowLog < NetOptConstants.MIN_WINDOW_LOG || largeWindowLog > NetOptConstants.MAX_WINDOW_LOG) {
                throw new IllegalArgumentException("Invalid largeWindowLog: " + largeWindowLog);
            }
        }
        return new NegotiateParamsPayload(protoVer, caps, cacheCfg, largeWindowLog);
    }

    private static int readRequiredVarInt(ByteBuf in, String field) {
        if (!in.isReadable()) {
            throw new IllegalArgumentException("Truncated NegotiateParamsPayload field: " + field);
        }
        return VarIntCodec.read(in);
    }

    public byte[] toBytes() {
        ByteBuf buf = Unpooled.buffer(24);
        try {
            encode(buf);
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
        }
    }

    public static NegotiateParamsPayload fromBytes(byte[] bytes) {
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            return decode(buf);
        } finally {
            buf.release();
        }
    }
}
