package pwt.netopt.core.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;

/**
 * 每连接复用的 Direct {@link ByteBuf} 批帧拼装器。
 * <p>
 * 写入每个子单元时先写 {@code VarInt(subLen)} 再写入单元字节；
 * 若当前批次仅含 1 个子单元（{@code entryCount == 1}），{@link #peekBatch()} 会直接跳过首个 {@code subLen} 头（零拷贝切片），
 * 作为单包帧（{@code FLAG_BATCH = 0}）发出，省去 1–2 字节额外开销。
 * <p>
 * 启用 S2C 会话缓存时，{@code rawBytes} 始终累计原始未压缩包体字节数（即使以 2–3 B {@code CACHE_TAG_REF} 写入），
 * 且控制单元（{@code CACHE_TAG_EVICT} / {@code CACHE_TAG_CLEAR}）仅计入 {@code entryCount} 而不计入逻辑 {@code packetCount}。
 */
public final class BatchAccumulator implements AutoCloseable {
    private final ByteBufAllocator alloc;
    private final int initialCapacity;
    private final int maxBatchBytes;

    private ByteBuf buffer;
    private int entryCount;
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
        return entryCount == 0;
    }

    public int entryCount() {
        return entryCount;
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
        return canFitEncodedBytes(entrySize);
    }

    /**
     * 检查是否还能容纳 {@code encodedBytes} 字节（已包含各子单元的 {@code VarInt(subLen)} 前缀长度）。
     */
    public boolean canFitEncodedBytes(int encodedBytes) {
        if (closed) {
            return false;
        }
        return entryCount == 0
                ? encodedBytes <= maxBatchBytes
                : buffer.readableBytes() + encodedBytes <= maxBatchBytes;
    }

    /**
     * 将一个完整原版包追加到批缓冲区（v1 无缓存标记模式）。不会释放 {@code packet}。
     */
    public void append(ByteBuf packet) {
        ensureOpen();
        int len = packet.readableBytes();
        int headerSize = VarIntCodec.encodedSize(len);
        buffer.ensureWritable(headerSize + len);
        VarIntCodec.write(buffer, len);
        buffer.writeBytes(packet, packet.readerIndex(), len);
        recordEntry(headerSize, 1, len);
    }

    /**
     * 追加一个 {@code CACHE_TAG_PLAIN} 子包：{@code [VarInt(1 + rawLen)][0x00][rawBytes]}。不会释放 {@code packet}。
     */
    public void appendPlainTagged(ByteBuf packet) {
        ensureOpen();
        int rawLen = packet.readableBytes();
        int unitLen = 1 + rawLen;
        int headerSize = VarIntCodec.encodedSize(unitLen);
        buffer.ensureWritable(headerSize + unitLen);
        VarIntCodec.write(buffer, unitLen);
        buffer.writeByte(NetOptConstants.CACHE_TAG_PLAIN);
        buffer.writeBytes(packet, packet.readerIndex(), rawLen);
        recordEntry(headerSize, 1, rawLen);
    }

    /**
     * 追加一个 {@code CACHE_TAG_STORE} 子包：{@code [VarInt(1 + varInt(slotId) + rawLen)][0x01][VarInt slotId][rawBytes]}。不会释放 {@code packet}。
     */
    public void appendStoreTagged(int slotId, ByteBuf packet) {
        ensureOpen();
        int rawLen = packet.readableBytes();
        int unitLen = 1 + VarIntCodec.encodedSize(slotId) + rawLen;
        int headerSize = VarIntCodec.encodedSize(unitLen);
        buffer.ensureWritable(headerSize + unitLen);
        VarIntCodec.write(buffer, unitLen);
        buffer.writeByte(NetOptConstants.CACHE_TAG_STORE);
        VarIntCodec.write(buffer, slotId);
        buffer.writeBytes(packet, packet.readerIndex(), rawLen);
        recordEntry(headerSize, 1, rawLen);
    }

    /**
     * 追加一个 {@code CACHE_TAG_REF} 子包：{@code [VarInt(1 + varInt(slotId))][0x02][VarInt slotId]}，
     * 同时按原始未压缩包体长度 {@code originalRawLen} 累计 {@link #rawBytes()}。
     */
    public void appendRefTagged(int slotId, int originalRawLen) {
        ensureOpen();
        int unitLen = 1 + VarIntCodec.encodedSize(slotId);
        int headerSize = VarIntCodec.encodedSize(unitLen);
        buffer.ensureWritable(headerSize + unitLen);
        VarIntCodec.write(buffer, unitLen);
        buffer.writeByte(NetOptConstants.CACHE_TAG_REF);
        VarIntCodec.write(buffer, slotId);
        recordEntry(headerSize, 1, originalRawLen);
    }

    /**
     * 追加一个 {@code CACHE_TAG_EVICT} 控制单元：{@code [VarInt(1 + varInt(slotId))][0x04][VarInt slotId]}（不计入逻辑包数与原包字节数）。
     */
    public void appendEvictTagged(int slotId) {
        ensureOpen();
        int unitLen = 1 + VarIntCodec.encodedSize(slotId);
        int headerSize = VarIntCodec.encodedSize(unitLen);
        buffer.ensureWritable(headerSize + unitLen);
        VarIntCodec.write(buffer, unitLen);
        buffer.writeByte(NetOptConstants.CACHE_TAG_EVICT);
        VarIntCodec.write(buffer, slotId);
        recordEntry(headerSize, 0, 0);
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("BatchAccumulator already closed");
        }
    }

    private void recordEntry(int headerSize, int logicalPackets, int originalRawBytes) {
        if (entryCount == 0) {
            firstSubLenHeaderSize = headerSize;
        }
        entryCount++;
        packetCount += logicalPackets;
        rawBytes += originalRawBytes;
    }

    /**
     * 取出当前批次载荷视图；调用方须在完成压缩/写出后调用 {@link #clear()} 复位缓冲区。
     * 注意：返回的 {@link ByteBuf} 为内部缓冲区的临时视图（未 retain），严禁异步持有或释放。
     */
    public DrainedBatch peekBatch() {
        if (entryCount == 0) {
            return null;
        }
        if (entryCount == 1) {
            ByteBuf singleView = buffer.slice(
                    buffer.readerIndex() + firstSubLenHeaderSize,
                    buffer.readableBytes() - firstSubLenHeaderSize
            );
            return new DrainedBatch(singleView, packetCount, rawBytes, false);
        }
        return new DrainedBatch(buffer.slice(buffer.readerIndex(), buffer.readableBytes()), packetCount, rawBytes, true);
    }

    /**
     * 清空缓冲并保留底层 Direct 内存供下一批复用；若曾因 Bundle 暴涨超过 maxBatchBytes，则缩容回收。
     */
    public void clear() {
        entryCount = 0;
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
            entryCount = 0;
            packetCount = 0;
            rawBytes = 0;
            firstSubLenHeaderSize = 0;
        }
    }

    public record DrainedBatch(ByteBuf payload, int packetCount, int rawBytes, boolean batch) {
    }
}
