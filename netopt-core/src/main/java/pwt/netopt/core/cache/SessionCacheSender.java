package pwt.netopt.core.cache;

import io.netty.buffer.ByteBuf;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.protocol.NetOptConstants;
import pwt.netopt.core.protocol.VarIntCodec;

import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Velocity / 服务端侧 S2C 会话内非对称单端 LRU 缓存决策器（仅存元数据，不存包体）。
 * <p>
 * 非线程安全，必须仅在所属连接的 Netty EventLoop 线程中使用。
 * <p>
 * 字节账本严格对齐保证：
 * <ul>
 *   <li>当单次覆写最老槽位 {@code targetSlot} 即可满足 {@code usedBytes + rawLen <= maxCacheBytes} 时，
 *       仅发射 {@code CACHE_TAG_STORE(targetSlot, rawBytes)}，无任何额外控制开销；</li>
 *   <li>当新大包需要同时淘汰多个较小旧槽位才能满足 {@code maxCacheBytes} 时，
 *       除复用首个最老槽位 {@code targetSlot} 外，其余被淘汰的旧槽位会记录在 {@link LookupResult#evictedSlots()} 中，
 *       由编码器紧邻发射 {@code CACHE_TAG_EVICT(slotId)} 同步扣减接收端账本，确保双端 {@code usedBytes} 永不漂移。</li>
 * </ul>
 */
public final class SessionCacheSender {
    private static final int[] EMPTY_INT_ARRAY = new int[0];
    private static final LookupResult PLAIN_RESULT =
            new LookupResult(NetOptConstants.CACHE_TAG_PLAIN, -1, EMPTY_INT_ARRAY);

    /**
     * 查找或分配结果。
     */
    public record LookupResult(byte tag, int slotId, int[] evictedSlots) {
        public boolean isHit() {
            return tag == NetOptConstants.CACHE_TAG_REF;
        }

        public boolean isStore() {
            return tag == NetOptConstants.CACHE_TAG_STORE;
        }

        public boolean isPlain() {
            return tag == NetOptConstants.CACHE_TAG_PLAIN;
        }
    }

    private final int maxSlots;
    private final int maxCacheBytes;
    private final int minEntryBytes;
    private final int maxEntryBytes;
    private final LinkedHashMap<PacketHash128.CacheKey, Integer> lru;
    private final int[] slotSizes;
    private final int[] freeStack;
    private int freeTop;
    private int nextFreshSlot;
    private int usedBytes;

    public SessionCacheSender(NetOptCodecConfig.SessionCacheConfig config) {
        if (config == null || !config.enabled()) {
            throw new IllegalArgumentException("SessionCacheSender requires an enabled SessionCacheConfig");
        }
        this.maxSlots = config.maxSlots();
        this.maxCacheBytes = config.maxCacheBytes();
        this.minEntryBytes = config.minEntryBytes();
        this.maxEntryBytes = Math.min(config.maxEntryBytes(), config.maxCacheBytes());
        this.lru = new LinkedHashMap<>(Math.min(maxSlots, 256), 0.75f, true);
        this.slotSizes = new int[maxSlots];
        this.freeStack = new int[maxSlots];
    }

    /**
     * 若包长满足缓存区间，计算内容哈希键；否则返回 {@code null}（表示走 PLAIN 明文）。
     * 不会修改 {@code packet} 的读写索引、引用计数或任何缓存状态。
     */
    public PacketHash128.CacheKey hashIfEligible(ByteBuf packet) {
        int rawLen = packet.readableBytes();
        if (rawLen < minEntryBytes || rawLen > maxEntryBytes) {
            return null;
        }
        return PacketHash128.hash(packet);
    }

    /**
     * 纯只读预测某包进入带 CacheTag 批帧所需的编码字节数（含 VarInt 单元长度头与预期 EVICT 单元）。
     * <p>
     * 严禁修改 LRU 访问顺序、槽位表或字节账本，供编码器在可能触发同步回调重入的
     * {@code flushBatch()} 之前判断是否需要先排空旧批次。
     */
    public int predictTaggedBatchBytes(PacketHash128.CacheKey key, int rawLen) {
        if (key == null || rawLen < minEntryBytes || rawLen > maxEntryBytes) {
            int unitLen = 1 + rawLen;
            return VarIntCodec.encodedSize(unitLen) + unitLen;
        }
        // LinkedHashMap.containsKey 仅做只读节点查找，不触发 afterNodeAccess，不改变 LRU 顺序
        if (lru.containsKey(key)) {
            int maxSlotLen = VarIntCodec.encodedSize(Math.max(0, maxSlots - 1));
            int unitLen = 1 + maxSlotLen;
            return VarIntCodec.encodedSize(unitLen) + unitLen;
        }
        if (lru.size() < maxSlots && (long) usedBytes + rawLen <= maxCacheBytes) {
            int slotId = freeTop > 0 ? freeStack[freeTop - 1] : nextFreshSlot;
            int storeUnitLen = 1 + VarIntCodec.encodedSize(slotId) + rawLen;
            return VarIntCodec.encodedSize(storeUnitLen) + storeUnitLen;
        }
        Iterator<Map.Entry<PacketHash128.CacheKey, Integer>> it = lru.entrySet().iterator();
        if (!it.hasNext()) {
            int unitLen = 1 + rawLen;
            return VarIntCodec.encodedSize(unitLen) + unitLen;
        }
        int targetSlot = it.next().getValue();
        int simUsed = usedBytes - slotSizes[targetSlot];
        int total = 0;
        while ((long) simUsed + rawLen > maxCacheBytes && it.hasNext()) {
            int evictedSlot = it.next().getValue();
            simUsed -= slotSizes[evictedSlot];
            int evUnitLen = 1 + VarIntCodec.encodedSize(evictedSlot);
            total += VarIntCodec.encodedSize(evUnitLen) + evUnitLen;
        }
        int storeUnitLen = 1 + VarIntCodec.encodedSize(targetSlot) + rawLen;
        total += VarIntCodec.encodedSize(storeUnitLen) + storeUnitLen;
        return total;
    }

    /**
     * 对单个 S2C 原始包执行内容寻址查询或 LRU 槽位分配。
     * 不会修改 {@code packet} 的读写索引与引用计数。
     */
    public LookupResult lookupOrAllocate(ByteBuf packet) {
        return lookupOrAllocate(hashIfEligible(packet), packet.readableBytes());
    }

    /**
     * 基于预先计算好的 {@link PacketHash128.CacheKey} 执行内容寻址查询或 LRU 槽位分配，避免重复哈希。
     */
    public LookupResult lookupOrAllocate(PacketHash128.CacheKey key, int rawLen) {
        if (key == null || rawLen < minEntryBytes || rawLen > maxEntryBytes) {
            return PLAIN_RESULT;
        }

        Integer existing = lru.get(key);
        if (existing != null) {
            return new LookupResult(NetOptConstants.CACHE_TAG_REF, existing, EMPTY_INT_ARRAY);
        }

        // 快速路径：仍有空闲槽位且未触发字节上限
        if (lru.size() < maxSlots && (long) usedBytes + rawLen <= maxCacheBytes) {
            int slotId = allocateFreeSlot();
            lru.put(key, slotId);
            slotSizes[slotId] = rawLen;
            usedBytes += rawLen;
            return new LookupResult(NetOptConstants.CACHE_TAG_STORE, slotId, EMPTY_INT_ARRAY);
        }

        // 需要按 LRU 最老顺序回收至少 1 个旧槽位；首个被回收槽位直接复用为 targetSlot
        Iterator<Map.Entry<PacketHash128.CacheKey, Integer>> it = lru.entrySet().iterator();
        if (!it.hasNext()) {
            // 理论上不可达（rawLen <= maxEntryBytes <= maxCacheBytes 且 maxSlots >= 1），兜底直通
            return PLAIN_RESULT;
        }
        Map.Entry<PacketHash128.CacheKey, Integer> oldest = it.next();
        int targetSlot = oldest.getValue();
        it.remove();
        usedBytes -= slotSizes[targetSlot];
        slotSizes[targetSlot] = 0;

        int[] extraEvicted = EMPTY_INT_ARRAY;
        int extraCount = 0;
        while ((long) usedBytes + rawLen > maxCacheBytes && it.hasNext()) {
            Map.Entry<PacketHash128.CacheKey, Integer> nextOldest = it.next();
            int evictedSlot = nextOldest.getValue();
            it.remove();
            usedBytes -= slotSizes[evictedSlot];
            slotSizes[evictedSlot] = 0;
            freeStack[freeTop++] = evictedSlot;

            if (extraCount == extraEvicted.length) {
                extraEvicted = extraCount == 0 ? new int[4] : Arrays.copyOf(extraEvicted, extraCount * 2);
            }
            extraEvicted[extraCount++] = evictedSlot;
        }

        lru.put(key, targetSlot);
        slotSizes[targetSlot] = rawLen;
        usedBytes += rawLen;

        int[] finalEvicted = extraCount == 0
                ? EMPTY_INT_ARRAY
                : (extraCount == extraEvicted.length ? extraEvicted : Arrays.copyOf(extraEvicted, extraCount));
        return new LookupResult(NetOptConstants.CACHE_TAG_STORE, targetSlot, finalEvicted);
    }

    private int allocateFreeSlot() {
        if (freeTop > 0) {
            return freeStack[--freeTop];
        }
        return nextFreshSlot++;
    }

    public void clear() {
        lru.clear();
        Arrays.fill(slotSizes, 0);
        freeTop = 0;
        nextFreshSlot = 0;
        usedBytes = 0;
    }

    public int usedBytes() {
        return usedBytes;
    }

    public int entryCount() {
        return lru.size();
    }

    public int maxSlots() {
        return maxSlots;
    }

    public int maxCacheBytes() {
        return maxCacheBytes;
    }

    public int minEntryBytes() {
        return minEntryBytes;
    }

    public int maxEntryBytes() {
        return maxEntryBytes;
    }
}
