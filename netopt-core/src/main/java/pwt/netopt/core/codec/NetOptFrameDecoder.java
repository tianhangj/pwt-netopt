package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.util.ReferenceCountUtil;
import pwt.netopt.core.cache.SessionCacheReceiver;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.List;

/**
 * {@code NetOptFrame} 解码器：
 * <pre>
 * [VarInt frameLen][byte flags][payload (frameLen - 1 bytes)]
 * </pre>
 * <ul>
 *   <li>支持 {@code FLAG_RESET_DICT (0x04)} 空同步帧或携带数据的重置帧（同时重置小包与大包 Zstd 窗口，保留 S2C 会话缓存）；</li>
 *   <li>支持 {@code FLAG_COMPRESSED (0x01)} 流式 Zstd 解压；</li>
 *   <li>支持 {@code FLAG_BATCH (0x02)} 批帧拆分并逐个向后递交独立 {@link ByteBuf}；</li>
 *   <li>支持 {@code FLAG_CACHE_TAGGED (0x08)} S2C 会话缓存解包（v2 {@code PLAIN/STORE/REF/CLEAR/EVICT} 与 v3 大包紧凑 2-bit token 流）；</li>
 *   <li>支持 {@code FLAG_LARGE_FRAME (0x10)} S2C 独立大包流解压与 FastCDC 块级重建；</li>
 *   <li>严格配对释放所有中间缓冲，并在 {@code channelInactive}/{@code handlerRemoved0} 幂等释放原生 Zstd 上下文与会话缓存。</li>
 * </ul>
 */
public class NetOptFrameDecoder extends ByteToMessageDecoder {
    private final NetOptCodecConfig config;
    private final boolean c2sDirection;
    private final TrafficObserver observer;
    private ZstdStreamContext zstd;
    private ZstdStreamContext largeZstd;
    private SessionCacheReceiver sessionCache;

    public NetOptFrameDecoder(NetOptCodecConfig config, boolean c2sDirection) {
        this(config, c2sDirection, TrafficObserver.NOOP);
    }

    public NetOptFrameDecoder(NetOptCodecConfig config, boolean c2sDirection, TrafficObserver observer) {
        this.config = config;
        this.c2sDirection = c2sDirection;
        this.observer = observer != null ? observer : TrafficObserver.NOOP;
        this.zstd = config.zstdEnabled() ? ZstdStreamContext.forDecoder(config) : null;
        this.largeZstd = (!c2sDirection && config.zstdEnabled() && config.largePacket().enabled())
                ? ZstdStreamContext.forLargeDecoder(config)
                : null;
        this.sessionCache = (!c2sDirection && config.sessionCache().enabled())
                ? new SessionCacheReceiver(config.sessionCache())
                : null;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (in.isReadable()) {
            in.markReaderIndex();
            int frameLen = VarIntCodec.tryReadLength(in);
            if (frameLen < 0) {
                return;
            }
            in.resetReaderIndex();
            int varIntLen = VarIntCodec.encodedSize(frameLen);

            if (frameLen < 1 || frameLen > config.maxFrameBytes()) {
                throw new CorruptedFrameException("Invalid NetOpt frame length: " + frameLen);
            }
            if (in.readableBytes() < varIntLen + frameLen) {
                return;
            }

            // 消费 frameLen VarInt + flags + payload
            in.skipBytes(varIntLen);
            byte flags = in.readByte();
            int payloadLen = frameLen - 1;
            int wireBytes = varIntLen + frameLen;

            boolean resetDict = (flags & NetOptConstants.FLAG_RESET_DICT) != 0;
            boolean compressed = (flags & NetOptConstants.FLAG_COMPRESSED) != 0;
            boolean batch = (flags & NetOptConstants.FLAG_BATCH) != 0;
            boolean cacheTagged = (flags & NetOptConstants.FLAG_CACHE_TAGGED) != 0;
            boolean largeFrame = (flags & NetOptConstants.FLAG_LARGE_FRAME) != 0;

            if (resetDict) {
                if (zstd != null) {
                    zstd.resetDecompressor();
                }
                if (largeZstd != null) {
                    largeZstd.resetDecompressor();
                }
            }

            if (payloadLen == 0) {
                // 空同步帧（典型用途：切服 RESET_DICT，不清空 S2C 会话缓存）
                if (!resetDict) {
                    throw new CorruptedFrameException("Empty NetOpt payload without FLAG_RESET_DICT");
                }
                continue;
            }

            if (largeFrame) {
                if (c2sDirection || !config.largePacket().enabled()) {
                    throw new CorruptedFrameException(
                            "Received FLAG_LARGE_FRAME while large-packet split is disabled or on C2S");
                }
                if (batch) {
                    throw new CorruptedFrameException("FLAG_LARGE_FRAME cannot be combined with FLAG_BATCH");
                }
                if (cacheTagged && sessionCache == null) {
                    throw new CorruptedFrameException(
                            "Received FLAG_LARGE_FRAME | FLAG_CACHE_TAGGED while session cache is disabled");
                }
                decodeLargeFrame(ctx, in, out, payloadLen, wireBytes, compressed, cacheTagged);
                continue;
            }

            if (cacheTagged && sessionCache == null) {
                throw new CorruptedFrameException("Received FLAG_CACHE_TAGGED frame while session cache is disabled");
            }

            ByteBuf rawPayload = null;
            boolean ownsRawPayload = false;
            try {
                if (compressed) {
                    if (zstd == null) {
                        throw new CorruptedFrameException("Received FLAG_COMPRESSED frame while Zstd is disabled");
                    }
                    ByteBuf compressedSlice = in.readSlice(payloadLen);
                    rawPayload = zstd.decompress(ctx.alloc(), compressedSlice);
                    ownsRawPayload = true;
                } else {
                    rawPayload = in.readRetainedSlice(payloadLen);
                    ownsRawPayload = true;
                }

                long rawBytes;
                int packetCount;
                if (!cacheTagged) {
                    rawBytes = rawPayload.readableBytes();
                    if (batch) {
                        packetCount = splitBatch(rawPayload, out);
                    } else {
                        out.add(rawPayload.retain());
                        packetCount = 1;
                    }
                } else if (batch) {
                    DecodedStats stats = splitCacheTaggedBatch(rawPayload, out);
                    rawBytes = stats.rawBytes;
                    packetCount = stats.packetCount;
                } else {
                    int unitRaw = decodeCacheUnit(rawPayload, out);
                    if (unitRaw >= 0) {
                        rawBytes = unitRaw;
                        packetCount = 1;
                    } else {
                        rawBytes = 0;
                        packetCount = 0;
                    }
                }

                if (c2sDirection) {
                    observer.onC2sFrame(rawBytes, wireBytes, packetCount);
                } else {
                    observer.onS2cFrame(rawBytes, wireBytes, packetCount, 1);
                }
            } finally {
                if (ownsRawPayload && rawPayload != null) {
                    ReferenceCountUtil.release(rawPayload);
                }
            }
        }
    }

    private void decodeLargeFrame(
            ChannelHandlerContext ctx,
            ByteBuf in,
            List<Object> out,
            int payloadLen,
            int wireBytes,
            boolean compressed,
            boolean cacheTagged
    ) {
        ByteBuf rawPayload = null;
        try {
            if (compressed) {
                if (largeZstd == null) {
                    throw new CorruptedFrameException("Received compressed FLAG_LARGE_FRAME while large Zstd is disabled");
                }
                ByteBuf compressedSlice = in.readSlice(payloadLen);
                rawPayload = largeZstd.decompress(ctx.alloc(), compressedSlice);
            } else {
                rawPayload = in.readRetainedSlice(payloadLen);
            }

            long rawBytes;
            if (cacheTagged) {
                ByteBuf reconstructed = decodeLargeTokenStream(ctx, rawPayload);
                rawBytes = reconstructed.readableBytes();
                out.add(reconstructed);
            } else {
                rawBytes = rawPayload.readableBytes();
                out.add(rawPayload.retain());
            }

            observer.onS2cFrame(rawBytes, wireBytes, 1, 1);
        } finally {
            if (rawPayload != null) {
                ReferenceCountUtil.release(rawPayload);
            }
        }
    }

    private ByteBuf decodeLargeTokenStream(ChannelHandlerContext ctx, ByteBuf units) {
        int initialCap = Math.min(Math.max(units.readableBytes(), 32768), config.maxFrameBytes());
        ByteBuf reconstructed = ctx.alloc().directBuffer(initialCap);
        boolean emittedData = false;
        try {
            while (units.isReadable()) {
                int h = VarIntCodec.read(units);
                if (h < 0) {
                    throw new CorruptedFrameException("Negative large-frame token header: " + h);
                }
                int op = h & 3;
                int slot = h >>> 2;
                switch (op) {
                    case NetOptConstants.LARGE_TOKEN_EVICT -> sessionCache.evict(slot);
                    case NetOptConstants.LARGE_TOKEN_REF -> {
                        ByteBuf loaded = sessionCache.load(slot);
                        try {
                            int len = loaded.readableBytes();
                            if ((long) reconstructed.readableBytes() + len > config.maxFrameBytes()) {
                                throw new CorruptedFrameException(
                                        "Reconstructed large frame exceeds maxFrameBytes: "
                                                + ((long) reconstructed.readableBytes() + len));
                            }
                            reconstructed.writeBytes(loaded);
                            emittedData = true;
                        } finally {
                            loaded.release();
                        }
                    }
                    case NetOptConstants.LARGE_TOKEN_PLAIN -> {
                        if (slot != 0) {
                            throw new CorruptedFrameException("Non-zero slot in LARGE_TOKEN_PLAIN: " + slot);
                        }
                        int len = VarIntCodec.read(units);
                        if (len < 0 || len > units.readableBytes()) {
                            throw new CorruptedFrameException(
                                    "Invalid large plain token length: " + len + " (remaining=" + units.readableBytes() + ")");
                        }
                        if ((long) reconstructed.readableBytes() + len > config.maxFrameBytes()) {
                            throw new CorruptedFrameException(
                                    "Reconstructed large frame exceeds maxFrameBytes: "
                                            + ((long) reconstructed.readableBytes() + len));
                        }
                        ByteBuf slice = units.readSlice(len);
                        reconstructed.writeBytes(slice);
                        emittedData = true;
                    }
                    case NetOptConstants.LARGE_TOKEN_STORE -> {
                        int len = VarIntCodec.read(units);
                        if (len < 0 || len > units.readableBytes()) {
                            throw new CorruptedFrameException(
                                    "Invalid large store token length: " + len + " (remaining=" + units.readableBytes() + ")");
                        }
                        if ((long) reconstructed.readableBytes() + len > config.maxFrameBytes()) {
                            throw new CorruptedFrameException(
                                    "Reconstructed large frame exceeds maxFrameBytes: "
                                            + ((long) reconstructed.readableBytes() + len));
                        }
                        ByteBuf slice = units.readSlice(len);
                        sessionCache.store(slot, slice);
                        reconstructed.writeBytes(slice);
                        emittedData = true;
                    }
                    default -> throw new CorruptedFrameException("Unknown large-frame token op: " + op);
                }
            }
            if (!emittedData) {
                throw new CorruptedFrameException("Large-frame token stream contained no data tokens");
            }
            return reconstructed;
        } catch (Throwable t) {
            reconstructed.release();
            throw t;
        }
    }

    private int splitBatch(ByteBuf batchBuf, List<Object> out) {
        int count = 0;
        int startOutSize = out.size();
        try {
            while (batchBuf.isReadable()) {
                int subLen = VarIntCodec.read(batchBuf);
                if (subLen < 0 || subLen > batchBuf.readableBytes()) {
                    throw new CorruptedFrameException(
                            "Invalid batch sub-packet length: " + subLen + " (remaining=" + batchBuf.readableBytes() + ")");
                }
                if (subLen > config.maxFrameBytes()) {
                    throw new CorruptedFrameException("Batch sub-packet exceeds maxFrameBytes: " + subLen);
                }
                out.add(batchBuf.readRetainedSlice(subLen));
                count++;
            }
            return count;
        } catch (Throwable t) {
            // 解包异常时释放本批已加入 out 的切片，杜绝 ByteBuf 泄漏
            for (int i = out.size() - 1; i >= startOutSize; i--) {
                ReferenceCountUtil.release(out.remove(i));
            }
            throw t;
        }
    }

    private DecodedStats splitCacheTaggedBatch(ByteBuf batchBuf, List<Object> out) {
        int count = 0;
        long totalRawBytes = 0;
        int startOutSize = out.size();
        try {
            while (batchBuf.isReadable()) {
                int subLen = VarIntCodec.read(batchBuf);
                if (subLen < 1 || subLen > batchBuf.readableBytes()) {
                    throw new CorruptedFrameException(
                            "Invalid cache-tagged sub-unit length: " + subLen + " (remaining=" + batchBuf.readableBytes() + ")");
                }
                if (subLen > config.maxFrameBytes()) {
                    throw new CorruptedFrameException("Cache-tagged sub-unit exceeds maxFrameBytes: " + subLen);
                }
                ByteBuf unit = batchBuf.readSlice(subLen);
                int unitRaw = decodeCacheUnit(unit, out);
                if (unitRaw >= 0) {
                    totalRawBytes += unitRaw;
                    count++;
                }
            }
            return new DecodedStats(totalRawBytes, count);
        } catch (Throwable t) {
            for (int i = out.size() - 1; i >= startOutSize; i--) {
                ReferenceCountUtil.release(out.remove(i));
            }
            throw t;
        }
    }

    /**
     * 解码单个带 1 字节 CacheTag 的单元：
     * 返回还原后的原始包字节数；对不向下游输出包的控制标签（{@code CLEAR} / {@code EVICT}）返回 {@code -1}。
     */
    private int decodeCacheUnit(ByteBuf unit, List<Object> out) {
        if (!unit.isReadable()) {
            throw new CorruptedFrameException("Empty cache-tagged unit");
        }
        byte tag = unit.readByte();
        return switch (tag) {
            case NetOptConstants.CACHE_TAG_PLAIN -> {
                int len = unit.readableBytes();
                out.add(unit.readRetainedSlice(len));
                yield len;
            }
            case NetOptConstants.CACHE_TAG_STORE -> {
                int slotId = VarIntCodec.read(unit);
                int len = unit.readableBytes();
                sessionCache.store(slotId, unit);
                unit.skipBytes(len);
                out.add(sessionCache.load(slotId));
                yield len;
            }
            case NetOptConstants.CACHE_TAG_REF -> {
                int slotId = VarIntCodec.read(unit);
                if (unit.isReadable()) {
                    throw new CorruptedFrameException("Trailing bytes after CACHE_TAG_REF: " + unit.readableBytes());
                }
                ByteBuf restored = sessionCache.load(slotId);
                int len = restored.readableBytes();
                out.add(restored);
                yield len;
            }
            case NetOptConstants.CACHE_TAG_CLEAR -> {
                if (unit.isReadable()) {
                    throw new CorruptedFrameException("Trailing bytes after CACHE_TAG_CLEAR: " + unit.readableBytes());
                }
                sessionCache.clear();
                yield -1;
            }
            case NetOptConstants.CACHE_TAG_EVICT -> {
                int slotId = VarIntCodec.read(unit);
                if (unit.isReadable()) {
                    throw new CorruptedFrameException("Trailing bytes after CACHE_TAG_EVICT: " + unit.readableBytes());
                }
                sessionCache.evict(slotId);
                yield -1;
            }
            default -> throw new CorruptedFrameException("Unknown cache tag: 0x" + String.format("%02X", tag));
        };
    }

    public void clearSessionCache() {
        SessionCacheReceiver cache = this.sessionCache;
        if (cache != null) {
            cache.clear();
        }
    }

    public boolean isSessionCacheEnabled() {
        return sessionCache != null;
    }

    public boolean isLargeSplitEnabled() {
        return !c2sDirection && config.largePacket().enabled();
    }

    public int sessionCacheUsedBytes() {
        return sessionCache == null ? 0 : sessionCache.usedBytes();
    }

    public int sessionCacheEntryCount() {
        return sessionCache == null ? 0 : sessionCache.entryCount();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        closeResources();
        super.channelInactive(ctx);
    }

    @Override
    protected void handlerRemoved0(ChannelHandlerContext ctx) throws Exception {
        closeResources();
        super.handlerRemoved0(ctx);
    }

    public void close() {
        closeResources();
    }

    private void closeResources() {
        ZstdStreamContext z = this.zstd;
        this.zstd = null;
        if (z != null) {
            z.close();
        }
        ZstdStreamContext lz = this.largeZstd;
        this.largeZstd = null;
        if (lz != null) {
            lz.close();
        }
        SessionCacheReceiver cache = this.sessionCache;
        this.sessionCache = null;
        if (cache != null) {
            cache.clear();
        }
    }

    private record DecodedStats(long rawBytes, int packetCount) {
    }
}
