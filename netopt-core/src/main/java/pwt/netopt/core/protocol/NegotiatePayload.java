package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import pwt.netopt.core.codec.NetOptCodecConfig;

/**
 * {@code pwt_netopt:negotiate_v1} (S2C) 协商载荷：
 * <pre>
 * v1 基础前缀：VarInt protoVer + byte caps + byte windowLog + VarInt maxBatchBytes
 * v2 可选尾部（仅当 (caps & CAP_SESSION_CACHE) != 0 时追加）：
 *   VarInt maxSlots + VarInt maxCacheBytes + VarInt minEntryBytes + VarInt maxEntryBytes
 * </pre>
 */
public record NegotiatePayload(
        int protocolVersion,
        byte caps,
        byte windowLog,
        int maxBatchBytes,
        NetOptCodecConfig.SessionCacheConfig sessionCache
) {
    public NegotiatePayload(int protocolVersion, byte caps, byte windowLog, int maxBatchBytes) {
        this(
                protocolVersion,
                caps,
                windowLog,
                maxBatchBytes,
                (caps & NetOptConstants.CAP_SESSION_CACHE) != 0
                        ? NetOptCodecConfig.SessionCacheConfig.DEFAULT
                        : NetOptCodecConfig.SessionCacheConfig.DISABLED
        );
    }

    public NegotiatePayload {
        if (sessionCache == null || (caps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
            sessionCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        }
        if (!sessionCache.enabled()) {
            caps = (byte) (caps & ~NetOptConstants.CAP_SESSION_CACHE);
        }
    }

    public static NegotiatePayload createDefault(boolean zstdEnabled, int maxBatchBytes) {
        return create(zstdEnabled, NetOptConstants.DEFAULT_WINDOW_LOG, maxBatchBytes);
    }

    /**
     * 向后兼容的 v1 构造工厂（不含 {@link NetOptConstants#CAP_SESSION_CACHE}）。
     */
    public static NegotiatePayload create(boolean zstdEnabled, int windowLog, int maxBatchBytes) {
        return create(zstdEnabled, windowLog, maxBatchBytes, NetOptCodecConfig.SessionCacheConfig.DISABLED);
    }

    /**
     * v2 构造工厂：仅当 {@code sessionCache} 启用时置位 {@link NetOptConstants#CAP_SESSION_CACHE} 并附加缓存参数。
     */
    public static NegotiatePayload create(
            boolean zstdEnabled,
            int windowLog,
            int maxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig sessionCache
    ) {
        byte caps = zstdEnabled ? NetOptConstants.CAP_V1_ALL : NetOptConstants.CAP_BATCH_FRAME;
        NetOptCodecConfig.SessionCacheConfig effectiveCache =
                (sessionCache != null && sessionCache.enabled())
                        ? sessionCache
                        : NetOptCodecConfig.SessionCacheConfig.DISABLED;
        if (effectiveCache.enabled()) {
            caps |= NetOptConstants.CAP_SESSION_CACHE;
        }
        byte safeWindowLog = (byte) Math.max(
                NetOptConstants.MIN_WINDOW_LOG,
                Math.min(NetOptConstants.MAX_WINDOW_LOG, windowLog)
        );
        int safeMaxBatch = Math.max(1024, Math.min(NetOptConstants.DEFAULT_MAX_FRAME_BYTES, maxBatchBytes));
        return new NegotiatePayload(
                NetOptConstants.PROTOCOL_VERSION,
                caps,
                safeWindowLog,
                safeMaxBatch,
                effectiveCache
        );
    }

    public boolean supportsZstd() {
        return (caps & NetOptConstants.CAP_ZSTD_STREAM) != 0;
    }

    public boolean supportsBatch() {
        return (caps & NetOptConstants.CAP_BATCH_FRAME) != 0;
    }

    public boolean supportsSessionCache() {
        return (caps & NetOptConstants.CAP_SESSION_CACHE) != 0 && sessionCache.enabled();
    }

    public void encode(ByteBuf out) {
        VarIntCodec.write(out, protocolVersion);
        out.writeByte(caps);
        out.writeByte(windowLog);
        VarIntCodec.write(out, maxBatchBytes);
        if ((caps & NetOptConstants.CAP_SESSION_CACHE) != 0 && sessionCache.enabled()) {
            VarIntCodec.write(out, sessionCache.maxSlots());
            VarIntCodec.write(out, sessionCache.maxCacheBytes());
            VarIntCodec.write(out, sessionCache.minEntryBytes());
            VarIntCodec.write(out, sessionCache.maxEntryBytes());
        }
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

        NetOptCodecConfig.SessionCacheConfig cacheCfg = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        if ((caps & NetOptConstants.CAP_SESSION_CACHE) != 0) {
            if (in.isReadable()) {
                int maxSlots = readRequiredVarInt(in, "maxSlots");
                int maxCacheBytes = readRequiredVarInt(in, "maxCacheBytes");
                int minEntryBytes = readRequiredVarInt(in, "minEntryBytes");
                int maxEntryBytes = readRequiredVarInt(in, "maxEntryBytes");
                cacheCfg = new NetOptCodecConfig.SessionCacheConfig(
                        true, maxSlots, maxCacheBytes, minEntryBytes, maxEntryBytes);
            } else {
                cacheCfg = NetOptCodecConfig.SessionCacheConfig.DEFAULT;
            }
        }
        return new NegotiatePayload(protoVer, caps, windowLog, maxBatchBytes, cacheCfg);
    }

    private static int readRequiredVarInt(ByteBuf in, String field) {
        if (!in.isReadable()) {
            throw new IllegalArgumentException("Truncated NegotiatePayload session cache field: " + field);
        }
        return VarIntCodec.read(in);
    }

    public byte[] toBytes() {
        ByteBuf buf = Unpooled.buffer(32);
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
