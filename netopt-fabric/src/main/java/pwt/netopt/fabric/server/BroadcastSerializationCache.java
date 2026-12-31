package pwt.netopt.fabric.server;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ReferenceCountUtil;
import net.minecraft.network.ConnectionProtocol;
import net.minecraft.network.ProtocolInfo;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketFlow;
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
 * 服务端单 Tick 广播包一次序列化缓存（2-Hit 晋升、零锁、零跨 Tick 滞留、对协议/客户端/ViaVersion 100% 透明）。
 * <ul>
 *   <li>仅在主服务器线程访问 {@link IdentityHashMap}，非主线程发包直接返回 {@code null} 走常规路径；</li>
 *   <li>仅缓存严格白名单内的纯不可变、无玩家私有上下文的 PLAY 阶段广播包，绝对排除终止包、Bundle、可变引用包与第三方 CustomPayload；</li>
 *   <li><b>2-Hit 晋升</b>：首次见到某包实例时仅记录轻量哨兵（零 ByteBuf 分配、零主线程预编码），避免单接收者包白白消耗主线程 CPU；
 *       第二次在兼容上下文下见到同一实例时编码一次并存入缓存，第 3 次及以后直接零拷贝复用；</li>
 *   <li><b>安全共享上下文（{@link ShareContext}）</b>：当提供同服共享 {@code shareScope}（如服务器 {@code RegistryAccess} 且连接无 Via/Translator）时，
 *       校验 {@code protocolId / flow / codec.getClass() / shareScope ==} 以安全跨连接复用 MC 26.1.2 按连接 {@code bind} 的 {@link StreamCodec}；
 *       当 {@code shareScope == null} 时严格退化为 {@code codecIdentity == codec}；</li>
 *   <li>每次命中返回 {@link ByteBuf#retainedDuplicate()}，Tick 末与停服时在 {@code try/finally} 中全量 {@code release()} 并清空，杜绝堆外内存泄漏。</li>
 * </ul>
 */
public final class BroadcastSerializationCache {
    private static final int SENTINEL_CAP_MULTIPLIER = 4;

    private record ShareContext(
            ConnectionProtocol protocolId,
            PacketFlow flow,
            Class<?> codecClass,
            Object codecIdentity,
            Object shareScope
    ) {
        boolean isCompatible(ProtocolInfo<?> outboundProtocol, StreamCodec<?, ?> codec, Object incomingShareScope) {
            if (this.protocolId != outboundProtocol.id() || this.flow != outboundProtocol.flow()) {
                return false;
            }
            if (this.shareScope != null && incomingShareScope != null) {
                return this.shareScope == incomingShareScope && this.codecClass == codec.getClass();
            }
            if (this.shareScope == null && incomingShareScope == null) {
                return this.codecIdentity == codec;
            }
            return false;
        }
    }

    private record CacheEntry(ByteBuf buffer, ShareContext context, int encodedBytes) {}

    public record CacheStats(
            long hits,
            long misses,
            long firstSeenSkips,
            long skipsByLimit,
            long skipsCodecMismatch,
            long encodeFailures,
            long totalEncodeNanos,
            int activeEntries,
            int activeBytes
    ) {}

    private final IdentityHashMap<Packet<?>, CacheEntry> entries = new IdentityHashMap<>(256);
    private final IntSupplier maxEntriesSupplier;
    private final IntSupplier maxBytesSupplier;

    private volatile Thread mainThread;
    private int activeEncodedEntries;
    private int currentBytes;

    // 轻量诊断计数（主线程更新）
    private long hits;
    private long misses;
    private long firstSeenSkips;
    private long skipsByLimit;
    private long skipsCodecMismatch;
    private long encodeFailures;
    private long totalEncodeNanos;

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
     * 兼容 3 参入口（{@code shareScope = null}，严格按 {@code codecIdentity ==} 判定兼容性）。
     */
    public ByteBuf getOrEncode(Packet<?> packet, ByteBufAllocator allocator, ProtocolInfo<?> outboundProtocol) {
        return getOrEncode(packet, allocator, outboundProtocol, null);
    }

    /**
     * 尝试从单 Tick 缓存命中或按 2-Hit 策略首次记录哨兵、第二次编码入缓存、第三次起零拷贝复用。
     *
     * @param shareScope 同服共享作用域（例如服务器 {@code RegistryAccess}）；若连接含 ViaVersion/Translator 或未知上下文应传 {@code null}
     * @return 若命中或在第 2 次见到时成功入缓存，返回一个独立引用计数（{@code retainedDuplicate}）的 Pooled Direct {@link ByteBuf}；
     *         若为第 1 次见到、不满足条件、上下文不兼容、超过上限或编码失败则返回 {@code null}（走原版/EventLoop 编码路径）。
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public ByteBuf getOrEncode(Packet<?> packet,
                               ByteBufAllocator allocator,
                               ProtocolInfo<?> outboundProtocol,
                               Object shareScope) {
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

        int maxEntries = Math.max(1, maxEntriesSupplier.getAsInt());
        CacheEntry existing = entries.get(packet);
        if (existing == null) {
            int maxSentinelEntries = (int) Math.min((long) maxEntries * SENTINEL_CAP_MULTIPLIER, Integer.MAX_VALUE);
            if (entries.size() >= maxSentinelEntries) {
                skipsByLimit++;
                return null;
            }
            ShareContext ctx = new ShareContext(
                    outboundProtocol.id(),
                    outboundProtocol.flow(),
                    codec.getClass(),
                    codec,
                    shareScope
            );
            entries.put(packet, new CacheEntry(null, ctx, 0));
            firstSeenSkips++;
            return null;
        }

        if (!existing.context().isCompatible(outboundProtocol, codec, shareScope)) {
            skipsCodecMismatch++;
            return null;
        }

        if (existing.buffer() != null) {
            hits++;
            return existing.buffer().retainedDuplicate();
        }

        // 第 2 次命中兼容上下文：晋升为已编码缓存项
        int maxBytes = Math.max(1024, maxBytesSupplier.getAsInt());
        if (activeEncodedEntries >= maxEntries || currentBytes >= maxBytes) {
            skipsByLimit++;
            return null;
        }

        int initialCap = (packet instanceof ClientboundLevelChunkWithLightPacket) ? 32768 : 128;
        ByteBuf encoded = allocator.directBuffer(initialCap);
        long startNanos = System.nanoTime();
        try {
            codec.encode(encoded, packet);
            long elapsed = Math.max(0L, System.nanoTime() - startNanos);
            totalEncodeNanos += elapsed;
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
            entries.put(packet, new CacheEntry(encoded, existing.context(), size));
            activeEncodedEntries++;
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
            activeEncodedEntries = 0;
            currentBytes = 0;
            return;
        }
        try {
            for (CacheEntry entry : entries.values()) {
                if (entry.buffer() != null) {
                    ReferenceCountUtil.safeRelease(entry.buffer());
                }
            }
        } finally {
            entries.clear();
            activeEncodedEntries = 0;
            currentBytes = 0;
        }
    }

    public int activeEntries() {
        return activeEncodedEntries;
    }

    public int activeBytes() {
        return currentBytes;
    }

    public CacheStats stats() {
        return new CacheStats(
                hits,
                misses,
                firstSeenSkips,
                skipsByLimit,
                skipsCodecMismatch,
                encodeFailures,
                totalEncodeNanos,
                activeEncodedEntries,
                currentBytes
        );
    }

    public void resetStats() {
        hits = 0;
        misses = 0;
        firstSeenSkips = 0;
        skipsByLimit = 0;
        skipsCodecMismatch = 0;
        encodeFailures = 0;
        totalEncodeNanos = 0;
    }
}
