package pwt.netopt.fabric.server;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ReferenceCountUtil;
import net.minecraft.network.ConnectionProtocol;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.game.ClientboundBlockEventPacket;
import net.minecraft.network.protocol.game.ClientboundBlockUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundForgetLevelChunkPacket;
import net.minecraft.network.protocol.game.ClientboundLevelChunkWithLightPacket;
import net.minecraft.network.protocol.game.ClientboundLevelEventPacket;
import net.minecraft.network.protocol.game.ClientboundLightUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundMoveEntityPacket;
import net.minecraft.network.protocol.game.ClientboundRemoveEntitiesPacket;
import net.minecraft.network.protocol.game.ClientboundRotateHeadPacket;
import net.minecraft.network.protocol.game.ClientboundSectionBlocksUpdatePacket;
import net.minecraft.network.protocol.game.ClientboundSetEntityMotionPacket;
import net.minecraft.network.protocol.game.ClientboundSetPlayerTeamPacket;
import net.minecraft.network.protocol.game.ClientboundSetScorePacket;
import pwt.netopt.fabric.config.NetOptFabricConfig;

import java.util.IdentityHashMap;
import java.util.function.IntSupplier;

/**
 * 服务端单 Tick 广播包一次序列化缓存（零锁、零跨 Tick 滞留、对协议/客户端/ViaVersion 100% 透明）。
 * <ul>
 *   <li>仅在主服务器线程访问 {@link IdentityHashMap}，非主线程发包直接返回 {@code null} 走常规路径；</li>
 *   <li>仅缓存严格白名单内的纯不可变、无玩家私有上下文的 PLAY 阶段广播包，绝对排除终止包、Bundle、可变引用包与第三方 CustomPayload；</li>
 *   <li>通过 {@code codecIdentity} 校验当前连接的出站 {@link StreamCodec} 一致性，防止不同编码器实例串用字节；</li>
 *   <li>每次命中返回 {@link ByteBuf#retainedDuplicate()}，Tick 末与停服时在 {@code try/finally} 中全量 {@code release()} 并清空，杜绝堆外内存泄漏。</li>
 * </ul>
 */
public final class BroadcastSerializationCache {
    private record CacheEntry(ByteBuf buffer, Object codecIdentity, int encodedBytes) {}

    public record CacheStats(
            long hits,
            long misses,
            long skipsByLimit,
            long skipsCodecMismatch,
            long encodeFailures,
            int activeEntries,
            int activeBytes
    ) {}

    private final IdentityHashMap<Packet<?>, CacheEntry> entries = new IdentityHashMap<>(256);
    private final IntSupplier maxEntriesSupplier;
    private final IntSupplier maxBytesSupplier;

    private volatile Thread mainThread;
    private int currentBytes;

    // 轻量诊断计数（主线程更新）
    private long hits;
    private long misses;
    private long skipsByLimit;
    private long skipsCodecMismatch;
    private long encodeFailures;

    public BroadcastSerializationCache(NetOptFabricConfig config) {
        this(config::broadcastCacheMaxEntries, config::broadcastCacheMaxBytes);
    }

    public BroadcastSerializationCache(int maxEntries, int maxBytes) {
        this(() -> maxEntries, () -> maxBytes);
    }

    public BroadcastSerializationCache(IntSupplier maxEntriesSupplier, IntSupplier maxBytesSupplier) {
        this.maxEntriesSupplier = maxEntriesSupplier;
        this.maxBytesSupplier = maxBytesSupplier;
    }

    public void setMainThread(Thread thread) {
        this.mainThread = thread;
    }

    public Thread mainThread() {
        return this.mainThread;
    }

    public boolean isOnMainThread() {
        Thread expected = this.mainThread;
        return expected != null && Thread.currentThread() == expected;
    }

    /**
     * 严格白名单：仅允许已确认纯不可变、无玩家私有上下文、且非终止的 PLAY 阶段广播包。
     */
    public static boolean isCacheable(Packet<?> packet) {
        if (packet == null || packet.isTerminal()) {
            return false;
        }
        return packet instanceof ClientboundSetEntityMotionPacket
                || packet instanceof ClientboundMoveEntityPacket
                || packet instanceof ClientboundRotateHeadPacket
                || packet instanceof ClientboundSectionBlocksUpdatePacket
                || packet instanceof ClientboundBlockUpdatePacket
                || packet instanceof ClientboundBlockEventPacket
                || packet instanceof ClientboundLevelEventPacket
                || packet instanceof ClientboundRemoveEntitiesPacket
                || packet instanceof ClientboundForgetLevelChunkPacket
                || packet instanceof ClientboundSetScorePacket
                || packet instanceof ClientboundSetPlayerTeamPacket
                || packet instanceof ClientboundLevelChunkWithLightPacket
                || packet instanceof ClientboundLightUpdatePacket;
    }

    /**
     * 尝试从单 Tick 缓存命中或首次编码并存入缓存。
     *
     * @return 若命中或成功入缓存，返回一个独立引用计数（{@code retainedDuplicate}）的 Pooled Direct {@link ByteBuf}，
     *         由调用方负责释放/交由 Netty 管道消费；若不满足条件、超过上限或编码失败返回 {@code null}（走原版编码路径）。
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public ByteBuf getOrEncode(Packet<?> packet, ByteBufAllocator allocator, ProtocolInfo<?> outboundProtocol) {
        if (!isOnMainThread()) {
            return null;
        }
        if (allocator == null || outboundProtocol == null || outboundProtocol.id() != ConnectionProtocol.PLAY) {
            return null;
        }
        if (!isCacheable(packet)) {
            return null;
        }
        StreamCodec codec = outboundProtocol.codec();
        if (codec == null) {
            return null;
        }

        CacheEntry existing = entries.get(packet);
        if (existing != null) {
            if (existing.codecIdentity() != codec) {
                skipsCodecMismatch++;
                return null;
            }
            hits++;
            return existing.buffer().retainedDuplicate();
        }

        int maxEntries = Math.max(1, maxEntriesSupplier.getAsInt());
        int maxBytes = Math.max(1024, maxBytesSupplier.getAsInt());
        if (entries.size() >= maxEntries || currentBytes >= maxBytes) {
            skipsByLimit++;
            return null;
        }

        int initialCap = (packet instanceof ClientboundLevelChunkWithLightPacket) ? 32768 : 128;
        ByteBuf encoded = allocator.directBuffer(initialCap);
        try {
            codec.encode(encoded, packet);
            int size = encoded.readableBytes();
            if (size <= 0) {
                encoded.release();
                return null;
            }
            if (currentBytes + size > maxBytes) {
                encoded.release();
                skipsByLimit++;
                return null;
            }
            entries.put(packet, new CacheEntry(encoded, codec, size));
            currentBytes += size;
            misses++;
            return encoded.retainedDuplicate();
        } catch (Throwable t) {
            encoded.release();
            encodeFailures++;
            return null;
        }
    }

    /**
     * 在每个 Server Tick 结束与停服时调用：释放全部缓存 Direct {@link ByteBuf} 并清空表。
     */
    public void clearAndRelease() {
        if (entries.isEmpty()) {
            currentBytes = 0;
            return;
        }
        try {
            for (CacheEntry entry : entries.values()) {
                ReferenceCountUtil.safeRelease(entry.buffer());
            }
        } finally {
            entries.clear();
            currentBytes = 0;
        }
    }

    public int activeEntries() {
        return entries.size();
    }

    public int activeBytes() {
        return currentBytes;
    }

    public CacheStats stats() {
        return new CacheStats(hits, misses, skipsByLimit, skipsCodecMismatch, encodeFailures, entries.size(), currentBytes);
    }

    public void resetStats() {
        hits = 0;
        misses = 0;
        skipsByLimit = 0;
        skipsCodecMismatch = 0;
        encodeFailures = 0;
    }
}
