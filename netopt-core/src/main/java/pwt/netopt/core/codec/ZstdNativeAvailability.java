package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.protocol.NetOptConstants;

/**
 * {@code zstd-jni} 原生库与流式上下文 ABI 可用性安全探测。
 * 即使平台/安全软件阻止原生库加载，或整合包存在不兼容的旧版 {@code zstd-jni}，
 * 也绝不抛异常崩溃或在切换阶段半途失败，而是提前感知并优雅降级。
 */
public final class ZstdNativeAvailability {
    private static final Logger LOGGER = LoggerFactory.getLogger(ZstdNativeAvailability.class);
    private static final boolean AVAILABLE;
    private static final Throwable LOAD_ERROR;

    static {
        boolean ok = false;
        Throwable error = null;
        try (ZstdStreamContext probeCtx = new ZstdStreamContext(
                NetOptConstants.DEFAULT_WINDOW_LOG,
                NetOptConstants.DEFAULT_COMPRESSION_LEVEL,
                4096,
                true,
                true
        )) {
            byte[] probe = new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
            ByteBuf src = Unpooled.wrappedBuffer(probe);
            ByteBuf compressed = null;
            ByteBuf decompressed = null;
            try {
                compressed = probeCtx.compress(UnpooledByteBufAllocator.DEFAULT, src);
                decompressed = probeCtx.decompress(UnpooledByteBufAllocator.DEFAULT, compressed);
                ok = decompressed.readableBytes() == probe.length;
                if (ok) {
                    for (int i = 0; i < probe.length; i++) {
                        if (decompressed.getByte(decompressed.readerIndex() + i) != probe[i]) {
                            ok = false;
                            break;
                        }
                    }
                }
                if (ok) {
                    probeCtx.resetCompressor();
                    probeCtx.resetDecompressor();
                } else {
                    error = new IllegalStateException("Zstd stream round-trip probe mismatch");
                }
            } finally {
                if (decompressed != null) decompressed.release();
                if (compressed != null) compressed.release();
                src.release();
            }
        } catch (Throwable t) {
            error = t;
            LOGGER.warn("[pwt-netopt] zstd-jni 原生库或流式上下文不可用，将自动降级: {}", t.toString());
        }
        AVAILABLE = ok;
        LOAD_ERROR = error;
    }

    private ZstdNativeAvailability() {
    }

    public static boolean isAvailable() {
        return AVAILABLE;
    }

    public static Throwable getLoadError() {
        return LOAD_ERROR;
    }
}
