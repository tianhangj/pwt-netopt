package pwt.netopt.core.codec;

/**
 * 传输层流量计量回调接口。
 * 供 {@code netopt-velocity} 直接在编码/解码器内部零额外开销采集原始字节、线缆字节、逻辑包数与帧数。
 */
public interface TrafficObserver {
    TrafficObserver NOOP = new TrafficObserver() {};

    default void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int frameCount) {
    }

    default void onC2sFrame(long rawBytes, long wireBytes, int packetCount) {
    }

    default void onS2cCacheEvent(long rawBytes, boolean hit) {
    }

    default void onS2cCacheEvent(long rawBytes, boolean hit, boolean store, int evictedCount, boolean largeCandidate) {
        onS2cCacheEvent(rawBytes, hit);
    }

    default void onS2cLargePacket(
            long rawBytes,
            long wireBytes,
            int chunkCount,
            int hitChunks,
            int storeChunks,
            int evictedSlots
    ) {
    }
}
