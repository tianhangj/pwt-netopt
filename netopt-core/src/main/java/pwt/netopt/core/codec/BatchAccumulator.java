package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;

/**
 * 每连接复用的 Direct {@link ByteBuf} 批帧拼装器。
 * <p>
 * 写入每个子包时先写 {@code VarInt(subLen)} 再写入子包字节；
 * 若当前批次仅含 1 个子包，{@link #drainPayload()} 会直接跳过首个 {@code subLen} 头（零拷贝切片），
 * 作为单包帧（{@code FLAG_BATCH = 0}）发出，省去 1–2 字节额外开销。
 */
public final class BatchAccumulator implements AutoCloseable {
    private final ByteBufAllocator alloc;
    private final int initialCapacity;
    private final int maxBatchBytes;

    private ByteBuf buffer;
    private int packetCount;
    private int rawBytes;
    private int firstSubLenHeaderSize;
    private boolean closed;

    public BatchAccumulator(ByteBufAllocator alloc, int maxBatchBytes) {
        this(alloc, NetOptConstants.DEFAULT_BATCH_INITIAL_CAPACITY, maxBatchBytes);
    }

    public BatchAccumulator(ByteBufAllocator alloc, int initialCapacity, int maxBatchBytes) {
        this.alloc = alloc;
        this.initialCapacity = Math.min(initialCapacity, maxBatchBytes);
        this.maxBatchBytes = maxBatchBytes;
        this.buffer = alloc.directBuffer(this.initialCapacity);
    }

    public boolean isEmpty() {
        return packetCount == 0;
    }

    public int packetCount() {
        return packetCount;
    }

    public int rawBytes() {
        return rawBytes;
    }

    public int bufferedWireBytes() {
        return buffer == null ? 0 : buffer.readableBytes();
    }

    public int maxBatchBytes() {
        return maxBatchBytes;
    }

    public boolean canFit(int packetLength) {
        if (closed) {
            return false;
        }
        int entrySize = VarIntCodec.encodedSize(packetLength) + packetLength;
        return packetCount == 0 ? entrySize <= maxBatchBytes : buffer.readableBytes() + entrySize <= maxBatchBytes;
    }

    /**
     * 将一个完整原版包追加到批缓冲区。不会释放 {@code packet}。
     */
    public void append(ByteBuf packet) {
        if (closed) {
            throw new IllegalStateException("BatchAccumulator already closed");
        }
        int len = packet.readableBytes();
        int headerSize = VarIntCodec.encodedSize(len);
        buffer.ensureWritable(headerSize + len);
        VarIntCodec.write(buffer, len);
        buffer.writeBytes(packet, packet.readerIndex(), len);
        if (packetCount == 0) {
            firstSubLenHeaderSize = headerSize;
        }
        packetCount++;
        rawBytes += len;
    }

    /**
     * 取出当前批次载荷视图并重置内部计数；调用方须在完成压缩/写出后调用 {@link #clear()} 复位缓冲区。
     * 注意：返回的 {@link ByteBuf} 为内部缓冲区的临时视图（未 retain），严禁异步持有或释放。
     */
    public DrainedBatch peekBatch() {
        if (packetCount == 0) {
            return null;
        }
        if (packetCount == 1) {
            ByteBuf singleView = buffer.slice(
                    buffer.readerIndex() + firstSubLenHeaderSize,
                    buffer.readableBytes() - firstSubLenHeaderSize
            );
            return new DrainedBatch(singleView, 1, rawBytes, false);
        }
        return new DrainedBatch(buffer.slice(buffer.readerIndex(), buffer.readableBytes()), packetCount, rawBytes, true);
    }

    /**
     * 清空缓冲并保留底层 Direct 内存供下一批复用；若曾因 Bundle 暴涨超过 maxBatchBytes，则缩容回收。
     */
    public void clear() {
        packetCount = 0;
        rawBytes = 0;
        firstSubLenHeaderSize = 0;
        if (buffer != null) {
            if (buffer.capacity() > Math.max(maxBatchBytes * 2, initialCapacity * 4)) {
                buffer.release();
                buffer = alloc.directBuffer(initialCapacity);
            } else {
                buffer.clear();
            }
        }
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            if (buffer != null) {
                buffer.release();
                buffer = null;
            }
            packetCount = 0;
            rawBytes = 0;
            firstSubLenHeaderSize = 0;
        }
    }

    public record DrainedBatch(ByteBuf payload, int packetCount, int rawBytes, boolean batch) {
    }
}
