package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import pwt.netopt.core.codec.NetOptCodecConfig;

/**
 * {@code pwt_netopt:negotiate_v1} (S2C) 首条协商载荷：
 * <pre>
 * 固定 v1 线缆格式（6 B，与 678267f / cff4468 / 新版客户端 100% 兼容）：
 *   VarInt protoVer + byte caps + byte windowLog + VarInt maxBatchBytes
 * </pre>
 * <p>
 * <b>向后兼容约束</b>：{@link #encode(ByteBuf)} 始终只写出上述固定 v1 前缀（绝不在 {@code negotiate_v1} 上追加尾部字节，
 * 避免旧版 678267f 客户端在 Minecraft {@code PacketDecoder} 中因多余字节报 {@code found N bytes extra} 断线）。
 * 当双方均置位 {@link NetOptConstants#CAP_EXT_PARAMS} 时，扩展缓存与大包窗口参数通过独立版本化通道
 * {@code pwt_netopt:params_v2}（{@link NegotiateParamsPayload}）在确认对端能力后交换。
 * <p>
 * {@link #decode(ByteBuf)} 仍兼容读取旧版 {@code cff4468} 服务端在 {@code negotiate_v1} 尾部内联附带的 v2/v3 参数。
 */
public record NegotiatePayload(
        int protocolVersion,
        byte caps,
        byte windowLog,
        int maxBatchBytes,
        NetOptCodecConfig.SessionCacheConfig sessionCache,
        byte largeWindowLog
) {
    public NegotiatePayload(int protocolVersion, byte caps, byte windowLog, int maxBatchBytes) {
        this(
                protocolVersion,
                caps,
                windowLog,
                maxBatchBytes,
                (caps & NetOptConstants.CAP_SESSION_CACHE) != 0
                        ? NetOptCodecConfig.SessionCacheConfig.DEFAULT
                        : NetOptCodecConfig.SessionCacheConfig.DISABLED,
                (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG
        );
    }

    public NegotiatePayload(
            int protocolVersion,
            byte caps,
            byte windowLog,
            int maxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig sessionCache
    ) {
        this(
                protocolVersion,
                caps,
                windowLog,
                maxBatchBytes,
                sessionCache,
                (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG
        );
    }

    public NegotiatePayload {
        if (sessionCache == null || (caps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
            sessionCache = NetOptCodecConfig.SessionCacheConfig.DISABLED;
        }
        if (!sessionCache.enabled()) {
            caps = (byte) (caps & ~NetOptConstants.CAP_SESSION_CACHE);
        }
        if ((caps & NetOptConstants.CAP_LARGE_SPLIT) == 0 || (caps & NetOptConstants.CAP_SESSION_CACHE) == 0) {
            caps = (byte) (caps & ~NetOptConstants.CAP_CDC_CACHE);
        }
        if ((caps & NetOptConstants.CAP_LARGE_SPLIT) == 0) {
            largeWindowLog = (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG;
        } else {
            largeWindowLog = (byte) Math.max(
                    NetOptConstants.MIN_WINDOW_LOG,
                    Math.min(NetOptConstants.MAX_WINDOW_LOG, largeWindowLog)
            );
        }
    }

    public static NegotiatePayload createDefault(boolean zstdEnabled, int maxBatchBytes) {
        return create(zstdEnabled, NetOptConstants.DEFAULT_WINDOW_LOG, maxBatchBytes);
    }

    /**
     * 向后兼容的 v1 构造工厂（不含 {@link NetOptConstants#CAP_SESSION_CACHE} 与 v3 能力）。
     */
    public static NegotiatePayload create(boolean zstdEnabled, int windowLog, int maxBatchBytes) {
        return create(zstdEnabled, windowLog, maxBatchBytes, NetOptCodecConfig.SessionCacheConfig.DISABLED);
    }

    /**
     * v2 构造工厂：当 {@code sessionCache} 启用时置位 {@link NetOptConstants#CAP_SESSION_CACHE} 与
     * {@link NetOptConstants#CAP_EXT_PARAMS}，线缆上仍保持严格 6 字节 v1 前缀。
     */
    public static NegotiatePayload create(
            boolean zstdEnabled,
            int windowLog,
            int maxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig sessionCache
    ) {
        return create(
                zstdEnabled,
                windowLog,
                maxBatchBytes,
                sessionCache,
                NetOptCodecConfig.LargePacketConfig.DISABLED
        );
    }

    /**
     * v3 构造工厂：支持大小包分流（{@link NetOptConstants#CAP_LARGE_SPLIT}）、FastCDC 缓存
     * （{@link NetOptConstants#CAP_CDC_CACHE}）与版本化参数通道（{@link NetOptConstants#CAP_EXT_PARAMS}）。
     */
    public static NegotiatePayload create(
            boolean zstdEnabled,
            int windowLog,
            int maxBatchBytes,
            NetOptCodecConfig.SessionCacheConfig sessionCache,
            NetOptCodecConfig.LargePacketConfig largePacket
    ) {
        byte caps = zstdEnabled ? NetOptConstants.CAP_V1_ALL : NetOptConstants.CAP_BATCH_FRAME;
        NetOptCodecConfig.SessionCacheConfig effectiveCache =
                (sessionCache != null && sessionCache.enabled())
                        ? sessionCache
                        : NetOptCodecConfig.SessionCacheConfig.DISABLED;
        if (effectiveCache.enabled()) {
            caps |= NetOptConstants.CAP_SESSION_CACHE;
            caps |= NetOptConstants.CAP_EXT_PARAMS;
        }
        byte safeLargeWindowLog = (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG;
        if (largePacket != null && largePacket.enabled()) {
            caps |= NetOptConstants.CAP_LARGE_SPLIT;
            caps |= NetOptConstants.CAP_EXT_PARAMS;
            if (largePacket.cdcEnabled() && effectiveCache.enabled()) {
                caps |= NetOptConstants.CAP_CDC_CACHE;
            }
            safeLargeWindowLog = (byte) Math.max(
                    NetOptConstants.MIN_WINDOW_LOG,
                    Math.min(NetOptConstants.MAX_WINDOW_LOG, largePacket.windowLog())
            );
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
                effectiveCache,
                safeLargeWindowLog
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

    public boolean supportsLargeSplit() {
        return (caps & NetOptConstants.CAP_LARGE_SPLIT) != 0;
    }

    public boolean supportsCdcCache() {
        return (caps & NetOptConstants.CAP_CDC_CACHE) != 0 && supportsLargeSplit() && supportsSessionCache();
    }

    public boolean supportsExtParams() {
        return (caps & NetOptConstants.CAP_EXT_PARAMS) != 0;
    }

    /**
     * 编码为严格 v1 线缆长度（6 字节）：严禁在 {@code negotiate_v1} 通道追加尾部字节以保障 678267f 客户端兼容。
     */
    public void encode(ByteBuf out) {
        VarIntCodec.write(out, protocolVersion);
        out.writeByte(caps);
        out.writeByte(windowLog);
        VarIntCodec.write(out, maxBatchBytes);
    }

    /**
     * 仅供兼容性测试模拟旧版 {@code cff4468} 服务端内联尾部格式，正式握手路径不得调用。
     */
    public void encodeLegacyInline(ByteBuf out) {
        encode(out);
        if ((caps & NetOptConstants.CAP_SESSION_CACHE) != 0 && sessionCache.enabled()) {
            VarIntCodec.write(out, sessionCache.maxSlots());
            VarIntCodec.write(out, sessionCache.maxCacheBytes());
            VarIntCodec.write(out, sessionCache.minEntryBytes());
            VarIntCodec.write(out, sessionCache.maxEntryBytes());
        }
        if ((caps & NetOptConstants.CAP_LARGE_SPLIT) != 0) {
            out.writeByte(largeWindowLog);
        }
    }

    public byte[] toLegacyInlineBytes() {
        ByteBuf buf = Unpooled.buffer(32);
        try {
            encodeLegacyInline(buf);
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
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

        byte largeWindowLog = (byte) NetOptConstants.DEFAULT_LARGE_WINDOW_LOG;
        if ((caps & NetOptConstants.CAP_LARGE_SPLIT) != 0 && in.isReadable()) {
            largeWindowLog = in.readByte();
            if (largeWindowLog < NetOptConstants.MIN_WINDOW_LOG || largeWindowLog > NetOptConstants.MAX_WINDOW_LOG) {
                throw new IllegalArgumentException("Invalid largeWindowLog: " + largeWindowLog);
            }
        }
        return new NegotiatePayload(protoVer, caps, windowLog, maxBatchBytes, cacheCfg, largeWindowLog);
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
