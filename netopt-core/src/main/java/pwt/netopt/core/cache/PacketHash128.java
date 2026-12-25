package pwt.netopt.core.cache;

import io.netty.buffer.ByteBuf;

import java.nio.ByteBuffer;
import java.security.DigestException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * S2C 大包内容寻址 128-bit 哈希工具（无外部依赖、线程安全、零每包堆数组分配）。
 * <p>
 * 当前采用 JDK 21 硬件加速 {@code SHA-256} 取前 16 字节并与 {@code rawLen} 组成
 * {@link CacheKey}，提供抗碰撞安全性与零字节级误命中保障；调用方仅依赖
 * {@link #hash(ByteBuf)} / {@link #hash(byte[])} 静态入口，便于未来按需替换为纯 Java XXH3-128。
 */
public final class PacketHash128 {
    private static final ThreadLocal<Scratch> THREAD_SCRATCH = ThreadLocal.withInitial(Scratch::new);

    private PacketHash128() {
    }

    /**
     * 内容寻址缓存键：{@code (128-bit hash, rawLen)}。
     */
    public record CacheKey(long high, long low, int rawLen) {
    }

    /**
     * 对 {@code packet} 当前可读区间计算 {@link CacheKey}。
     * 不会修改 {@code packet} 的 {@code readerIndex} / {@code writerIndex}，也不改变引用计数。
     */
    public static CacheKey hash(ByteBuf packet) {
        return hash(packet, packet.readerIndex(), packet.readableBytes());
    }

    /**
     * 对 {@code packet} 指定区间 {@code [index, index + length)} 计算 {@link CacheKey}。
     * 不会修改 {@code packet} 的读写索引与引用计数。
     */
    public static CacheKey hash(ByteBuf packet, int index, int length) {
        Scratch scratch = THREAD_SCRATCH.get();
        MessageDigest md = scratch.sha256;
        try {
            if (length > 0) {
                int nioCount = packet.nioBufferCount();
                if (nioCount == 1) {
                    md.update(packet.nioBuffer(index, length));
                } else if (nioCount > 1) {
                    for (ByteBuffer bb : packet.nioBuffers(index, length)) {
                        md.update(bb);
                    }
                } else {
                    int remaining = length;
                    int pos = index;
                    byte[] copyBuf = scratch.copyBuf;
                    while (remaining > 0) {
                        int chunk = Math.min(remaining, copyBuf.length);
                        packet.getBytes(pos, copyBuf, 0, chunk);
                        md.update(copyBuf, 0, chunk);
                        pos += chunk;
                        remaining -= chunk;
                    }
                }
            }
            return finishKey(md, scratch.digest, length);
        } catch (Throwable t) {
            md.reset();
            throw t;
        }
    }

    /**
     * 对字节数组计算 {@link CacheKey}。
     */
    public static CacheKey hash(byte[] bytes) {
        return hash(bytes, 0, bytes.length);
    }

    public static CacheKey hash(byte[] bytes, int offset, int length) {
        Scratch scratch = THREAD_SCRATCH.get();
        MessageDigest md = scratch.sha256;
        try {
            if (length > 0) {
                md.update(bytes, offset, length);
            }
            return finishKey(md, scratch.digest, length);
        } catch (Throwable t) {
            md.reset();
            throw t;
        }
    }

    private static CacheKey finishKey(MessageDigest md, byte[] digest, int rawLen) {
        try {
            md.digest(digest, 0, digest.length);
        } catch (DigestException e) {
            throw new IllegalStateException("Unexpected SHA-256 digest length failure", e);
        }
        long high = readBigEndianLong(digest, 0);
        long low = readBigEndianLong(digest, 8);
        return new CacheKey(high, low, rawLen);
    }

    private static long readBigEndianLong(byte[] b, int off) {
        return ((long) (b[off] & 0xFF) << 56)
                | ((long) (b[off + 1] & 0xFF) << 48)
                | ((long) (b[off + 2] & 0xFF) << 40)
                | ((long) (b[off + 3] & 0xFF) << 32)
                | ((long) (b[off + 4] & 0xFF) << 24)
                | ((long) (b[off + 5] & 0xFF) << 16)
                | ((long) (b[off + 6] & 0xFF) << 8)
                | ((long) (b[off + 7] & 0xFF));
    }

    private static final class Scratch {
        final MessageDigest sha256;
        final byte[] digest = new byte[32];
        final byte[] copyBuf = new byte[4096];

        Scratch() {
            try {
                this.sha256 = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("JDK SHA-256 unavailable", e);
            }
        }
    }
}
