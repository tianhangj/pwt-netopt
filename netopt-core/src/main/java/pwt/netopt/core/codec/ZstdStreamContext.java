package pwt.netopt.core.codec;

import com.github.luben.zstd.EndDirective;
import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdCompressCtx;
import com.github.luben.zstd.ZstdDecompressCtx;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.codec.DecoderException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.protocol.NetOptConstants;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 连接级流式 Zstd 压缩/解压原生上下文（直接操作 Netty Direct ByteBuf，避免 byte[] 堆拷贝）。
 * <p>
 * 注意：非线程安全，必须仅在所属 Netty Channel 的 EventLoop 线程中使用；
 * {@link #close()} 是幂等的，必须在 {@code channelInactive} 和 {@code handlerRemoved} 中调用。
 */
public final class ZstdStreamContext implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(ZstdStreamContext.class);

    /**
     * 兼容整合包中其他模组（如 Axiom）内置旧版 {@code zstd-jni} 覆盖类路径导致缺少
     * {@code ZstdDecompressCtx.setLongMax(int)} 的情况：
     * 存在时严格调用 {@code setLongMax(windowLog)}；不存在时安全跳过（libzstd 默认允许最大 windowLog=27，
     * 完全兼容 10..22 滑动窗口，且本类已强制校验 {@code maxDecompressedBytes} 防压缩炸弹）。
     */
    private static final MethodHandle DECOMPRESS_SET_LONG_MAX;

    static {
        MethodHandle mh = null;
        try {
            mh = MethodHandles.publicLookup().findVirtual(
                    ZstdDecompressCtx.class,
                    "setLongMax",
                    MethodType.methodType(ZstdDecompressCtx.class, int.class)
            );
        } catch (NoSuchMethodException | IllegalAccessException e) {
            LOGGER.info("[pwt-netopt] 当前运行环境中的 zstd-jni 未提供 ZstdDecompressCtx.setLongMax(int)（通常由其他模组内置旧版 zstd-jni 导致），将回退使用 libzstd 默认解压窗口上限（兼容 windowLog 10..22）。");
        }
        DECOMPRESS_SET_LONG_MAX = mh;
    }

    private final int windowLog;
    private final int defaultLevel;
    private final int maxDecompressedBytes;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private ZstdCompressCtx compressCtx;
    private ZstdDecompressCtx decompressCtx;

    public ZstdStreamContext(int windowLog, int defaultLevel, int maxDecompressedBytes,
                             boolean initCompressor, boolean initDecompressor) {
        this.windowLog = Math.max(
                NetOptConstants.MIN_WINDOW_LOG,
                Math.min(NetOptConstants.MAX_WINDOW_LOG, windowLog)
        );
        this.defaultLevel = defaultLevel;
        this.maxDecompressedBytes = maxDecompressedBytes;

        if (initCompressor) {
            ZstdCompressCtx ctx = new ZstdCompressCtx();
            configureCompressor(ctx, this.defaultLevel, this.windowLog);
            this.compressCtx = ctx;
        }
        if (initDecompressor) {
            ZstdDecompressCtx dctx = new ZstdDecompressCtx();
            configureDecompressor(dctx, this.windowLog);
            this.decompressCtx = dctx;
        }
    }

    /**
     * 仅通过 {@code setWindowLog} 配置滑动窗口，严禁误启用 LDM（{@code setLong} / {@code setEnableLongDistanceMatching}）。
     */
    private static void configureCompressor(ZstdCompressCtx ctx, int level, int windowLog) {
        ctx.setLevel(level);
        ctx.setWindowLog(windowLog);
        ctx.setContentSize(false);
        ctx.setChecksum(false);
    }

    /**
     * 仅通过 {@code setLongMax} 配置解压端允许的最大滑动窗口（旧版 zstd-jni 缺失该方法时安全跳过）。
     */
    private static void configureDecompressor(ZstdDecompressCtx dctx, int windowLog) {
        dctx.setMagicless(false);
        if (DECOMPRESS_SET_LONG_MAX != null) {
            try {
                DECOMPRESS_SET_LONG_MAX.invoke(dctx, windowLog);
            } catch (Throwable t) {
                throw new IllegalStateException("Failed to invoke ZstdDecompressCtx.setLongMax(" + windowLog + ")", t);
            }
        }
    }

    public static ZstdStreamContext forEncoder(NetOptCodecConfig config) {
        return new ZstdStreamContext(
                config.windowLog(),
                config.compressionLevel(),
                config.maxDecompressedBytes(),
                true,
                false
        );
    }

    public static ZstdStreamContext forDecoder(NetOptCodecConfig config) {
        return new ZstdStreamContext(
                config.windowLog(),
                config.compressionLevel(),
                config.maxDecompressedBytes(),
                false,
                true
        );
    }

    public static ZstdStreamContext forLargeEncoder(NetOptCodecConfig config) {
        NetOptCodecConfig.LargePacketConfig large = config.largePacket();
        return new ZstdStreamContext(
                large.windowLog(),
                large.compressionLevel(),
                config.maxDecompressedBytes(),
                true,
                false
        );
    }

    public static ZstdStreamContext forLargeDecoder(NetOptCodecConfig config) {
        NetOptCodecConfig.LargePacketConfig large = config.largePacket();
        return new ZstdStreamContext(
                large.windowLog(),
                large.compressionLevel(),
                config.maxDecompressedBytes(),
                false,
                true
        );
    }

    public int getWindowLog() {
        return windowLog;
    }

    public int getCurrentLevel() {
        return defaultLevel;
    }

    /**
     * 重置压缩端滑动窗口，并显式重新应用 level 与 windowLog 参数（防止原生 reset 清空参数）。
     */
    public void resetCompressor() {
        if (!closed.get() && compressCtx != null) {
            compressCtx.reset();
            configureCompressor(compressCtx, this.defaultLevel, this.windowLog);
        }
    }

    /**
     * 重置解压端滑动窗口，并显式重新应用 windowLogMax 参数（防止原生 reset 清空参数）。
     */
    public void resetDecompressor() {
        if (!closed.get() && decompressCtx != null) {
            decompressCtx.reset();
            configureDecompressor(decompressCtx, this.windowLog);
        }
    }

    /**
     * 流式压缩 {@code src}（不修改 {@code src} 的引用计数，但会推进其 readerIndex 至末尾）并返回新的 Direct {@link ByteBuf}。
     * 使用 {@link EndDirective#FLUSH} 结束块，保留连接级滑动窗口供后续帧跨帧复用字典。
     */
    public ByteBuf compress(ByteBufAllocator alloc, ByteBuf src) {
        if (closed.get() || compressCtx == null) {
            throw new IllegalStateException("ZstdCompressCtx is not initialized or already closed");
        }
        int readable = src.readableBytes();
        int initialCap = (int) Math.min(Math.max(readable + 64L, 128L), Zstd.compressBound(readable) + 64L);
        ByteBuf directSrc = ensureDirect(alloc, src);
        boolean tempSrc = directSrc != src;
        ByteBuf dst = alloc.directBuffer(initialCap);
        try {
            ByteBuffer srcNio = directSrc.nioBuffer(directSrc.readerIndex(), directSrc.readableBytes());
            boolean done = false;
            while (!done || srcNio.hasRemaining()) {
                if (dst.writableBytes() < 256) {
                    dst.ensureWritable(Math.max(dst.capacity(), 512));
                }
                int writerIndex = dst.writerIndex();
                ByteBuffer dstNio = dst.nioBuffer(writerIndex, dst.writableBytes());
                int dstStartPos = dstNio.position();
                int srcStartPos = srcNio.position();

                done = compressCtx.compressDirectByteBufferStream(dstNio, srcNio, EndDirective.FLUSH);

                int consumed = srcNio.position() - srcStartPos;
                int produced = dstNio.position() - dstStartPos;
                if (consumed > 0) {
                    directSrc.skipBytes(consumed);
                }
                if (produced > 0) {
                    dst.writerIndex(writerIndex + produced);
                }
                if (!done && consumed == 0 && produced == 0) {
                    dst.ensureWritable(Math.max(dst.capacity(), 1024));
                }
            }
            if (!tempSrc) {
                // src == directSrc already skipped to end
            } else {
                src.skipBytes(readable);
            }
            return dst;
        } catch (Throwable t) {
            dst.release();
            throw t;
        } finally {
            if (tempSrc) {
                directSrc.release();
            }
        }
    }

    /**
     * 流式解压 {@code src} 并返回新的 Direct {@link ByteBuf}。
     * 包含 {@code maxDecompressedBytes} 防压缩炸弹保护。
     */
    public ByteBuf decompress(ByteBufAllocator alloc, ByteBuf src) {
        if (closed.get() || decompressCtx == null) {
            throw new IllegalStateException("ZstdDecompressCtx is not initialized or already closed");
        }
        int readable = src.readableBytes();
        if (readable == 0) {
            return alloc.directBuffer(0, 0);
        }
        int initialCap = Math.min(Math.max(readable * 3, 256), Math.max(256, maxDecompressedBytes));
        ByteBuf directSrc = ensureDirect(alloc, src);
        boolean tempSrc = directSrc != src;
        ByteBuf dst = alloc.directBuffer(initialCap);
        try {
            ByteBuffer srcNio = directSrc.nioBuffer(directSrc.readerIndex(), directSrc.readableBytes());
            boolean frameEnd = false;
            while (!frameEnd || srcNio.hasRemaining()) {
                if (dst.writableBytes() < 256) {
                    int nextGrow = Math.min(Math.max(dst.capacity(), 1024), maxDecompressedBytes - dst.readableBytes());
                    if (nextGrow <= 0) {
                        throw new DecoderException("Decompressed frame exceeds maxDecompressedBytes=" + maxDecompressedBytes);
                    }
                    dst.ensureWritable(nextGrow);
                }
                int writerIndex = dst.writerIndex();
                ByteBuffer dstNio = dst.nioBuffer(writerIndex, dst.writableBytes());
                int dstStartPos = dstNio.position();
                int srcStartPos = srcNio.position();

                frameEnd = decompressCtx.decompressDirectByteBufferStream(dstNio, srcNio);

                int consumed = srcNio.position() - srcStartPos;
                int produced = dstNio.position() - dstStartPos;
                if (consumed > 0) {
                    directSrc.skipBytes(consumed);
                }
                if (produced > 0) {
                    dst.writerIndex(writerIndex + produced);
                    if (dst.readableBytes() > maxDecompressedBytes) {
                        throw new DecoderException("Decompressed frame exceeds maxDecompressedBytes=" + maxDecompressedBytes);
                    }
                }
                if (!frameEnd && consumed == 0 && produced == 0) {
                    if (!srcNio.hasRemaining() && dst.writableBytes() > 0) {
                        // 流式 Zstd 使用 EndDirective.FLUSH 保持跨帧窗口不断开；
                        // 当输入耗尽且目标仍有可写空间而无新输出时，说明本帧压缩块已全部解压完成。
                        break;
                    }
                    if (dst.readableBytes() >= maxDecompressedBytes) {
                        throw new DecoderException("Decompressed frame exceeds maxDecompressedBytes=" + maxDecompressedBytes);
                    }
                    int grow = Math.min(Math.max(dst.capacity(), 1024), maxDecompressedBytes - dst.readableBytes());
                    dst.ensureWritable(grow);
                }
            }
            if (tempSrc) {
                src.skipBytes(readable);
            }
            return dst;
        } catch (Throwable t) {
            dst.release();
            if (t instanceof DecoderException de) {
                throw de;
            }
            throw new DecoderException("Zstd stream decompression failed", t);
        } finally {
            if (tempSrc) {
                directSrc.release();
            }
        }
    }

    private static ByteBuf ensureDirect(ByteBufAllocator alloc, ByteBuf src) {
        if (src.isDirect() && src.nioBufferCount() == 1) {
            return src;
        }
        ByteBuf copy = alloc.directBuffer(src.readableBytes());
        copy.writeBytes(src, src.readerIndex(), src.readableBytes());
        return copy;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            ZstdCompressCtx c = this.compressCtx;
            this.compressCtx = null;
            if (c != null) {
                c.close();
            }
            ZstdDecompressCtx d = this.decompressCtx;
            this.decompressCtx = null;
            if (d != null) {
                d.close();
            }
        }
    }

    public boolean isClosed() {
        return closed.get();
    }

    /**
     * 仅用于诊断：返回推荐的默认 windowLog 对应的窗口字节数。
     */
    public static int defaultWindowBytes() {
        return 1 << NetOptConstants.DEFAULT_WINDOW_LOG;
    }
}
