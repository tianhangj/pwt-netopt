package pwt.netopt.core.cache;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.CorruptedFrameException;
import pwt.netopt.core.codec.NetOptCodecConfig;

import java.util.Arrays;

/**
 * Fabric 客户端侧 S2C 会话内纯执行端大包缓存（零哈希、零淘汰算法，完全按服务端下发的 {@code slotId} 存取）。
 * <p>
 * 非线程安全，必须仅在所属连接的 Netty EventLoop 线程中使用；
 * 任何非法 {@code slotId}、空槽位引用或 {@code maxCacheBytes} 越界都会立即抛出 {@link CorruptedFrameException}（fail-closed）。
 */
public final class SessionCacheReceiver {
    private final int maxSlots;
    private final int maxCacheBytes;
    private final int maxEntryBytes;
    private final byte[][] slots;
    private int usedBytes;
    private int entryCount;

    public SessionCacheReceiver(NetOptCodecConfig.SessionCacheConfig config) {
        if (config == null || !config.enabled()) {
            throw new IllegalArgumentException("SessionCacheReceiver requires an enabled SessionCacheConfig");
        }
        this.maxSlots = config.maxSlots();
        this.maxCacheBytes = config.maxCacheBytes();
        this.maxEntryBytes = Math.min(config.maxEntryBytes(), config.maxCacheBytes());
        this.slots = new byte[maxSlots][];
    }

    /**
     * 将 {@code payload} 当前可读字节拷贝写入 {@code slots[slotId]}。
     * 不修改 {@code payload} 的读写索引与引用计数，也不原地修改旧槽位数组（确保同批次先前 {@link #load} 的只读视图安全）。
     */
    public void store(int slotId, ByteBuf payload) {
        if (slotId < 0 || slotId >= maxSlots) {
            throw new CorruptedFrameException("Invalid session cache store slotId: " + slotId + " (maxSlots=" + maxSlots + ")");
        }
        int payloadLen = payload.readableBytes();
        if (payloadLen > maxEntryBytes) {
            throw new CorruptedFrameException(
                    "Session cache entry exceeds maxEntryBytes: " + payloadLen + " > " + maxEntryBytes);
        }
        byte[] old = slots[slotId];
        int oldLen = old != null ? old.length : 0;
        long projectedBytes = (long) usedBytes - oldLen + payloadLen;
        if (projectedBytes > maxCacheBytes) {
            throw new CorruptedFrameException(
                    "Session cache maxCacheBytes exceeded: " + projectedBytes + " > " + maxCacheBytes
                            + " (slotId=" + slotId + ", oldLen=" + oldLen + ", payloadLen=" + payloadLen + ")");
        }

        byte[] copy = new byte[payloadLen];
        payload.getBytes(payload.readerIndex(), copy);
        slots[slotId] = copy;
        usedBytes = (int) projectedBytes;
        if (old == null) {
            entryCount++;
        }
    }

    /**
     * 零拷贝回放指定槽位内容（每次调用返回拥有独立 {@code readerIndex} 的只读 {@link ByteBuf} 视图）。
     */
    public ByteBuf load(int slotId) {
        if (slotId < 0 || slotId >= maxSlots) {
            throw new CorruptedFrameException("Invalid session cache load slotId: " + slotId + " (maxSlots=" + maxSlots + ")");
        }
        byte[] data = slots[slotId];
        if (data == null) {
            throw new CorruptedFrameException("Session cache reference to empty slotId: " + slotId);
        }
        return Unpooled.wrappedBuffer(data).asReadOnly();
    }

    /**
     * 显式驱逐单个槽位（供大包挤占多个旧槽位时由服务端同步扣减接收端字节账本）。
     */
    public void evict(int slotId) {
        if (slotId < 0 || slotId >= maxSlots) {
            throw new CorruptedFrameException("Invalid session cache evict slotId: " + slotId + " (maxSlots=" + maxSlots + ")");
        }
        byte[] old = slots[slotId];
        if (old != null) {
            usedBytes -= old.length;
            slots[slotId] = null;
            entryCount--;
        }
    }

    public void clear() {
        Arrays.fill(slots, null);
        usedBytes = 0;
        entryCount = 0;
    }

    public int usedBytes() {
        return usedBytes;
    }

    public int entryCount() {
        return entryCount;
    }

    public int maxSlots() {
        return maxSlots;
    }

    public int maxCacheBytes() {
        return maxCacheBytes;
    }

    public int maxEntryBytes() {
        return maxEntryBytes;
    }
}
