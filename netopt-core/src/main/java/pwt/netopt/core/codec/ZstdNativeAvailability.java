package pwt.netopt.core.codec;

import com.github.luben.zstd.Zstd;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@code zstd-jni} 原生库可用性安全探测。
 * 即使平台/安全软件阻止原生库加载，也绝不抛异常崩溃，而是优雅降级为 batch-only 或原版。
 */
public final class ZstdNativeAvailability {
    private static final Logger LOGGER = LoggerFactory.getLogger(ZstdNativeAvailability.class);
    private static final boolean AVAILABLE;
    private static final Throwable LOAD_ERROR;

    static {
        boolean ok = false;
        Throwable error = null;
        try {
            byte[] probe = new byte[]{1, 2, 3, 4, 5, 6, 7, 8};
            byte[] compressed = Zstd.compress(probe, 1);
            byte[] decompressed = Zstd.decompress(compressed, probe.length);
            ok = decompressed.length == probe.length;
            if (!ok) {
                error = new IllegalStateException("Zstd round-trip probe length mismatch");
            }
        } catch (Throwable t) {
            error = t;
            LOGGER.warn("[pwt-netopt] zstd-jni 原生库不可用，将自动降级为仅合帧模式 (batch-only): {}", t.toString());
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
