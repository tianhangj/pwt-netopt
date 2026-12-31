package pwt.netopt.velocity.stats;

import java.util.Arrays;

/**
 * 轻量、零热路径分配的双层环形时间窗流量统计器，精确支持 {@code 1m / 5m / 1h}：
 * <ul>
 *   <li>第 1 层：300 个 1 秒槽（覆盖最近 5 分钟），精确统计 1m / 5m 总量、平均速率、1 秒峰值速率与 S2C 缓存命中；</li>
 *   <li>第 2 层：360 个 10 秒槽（覆盖最近 1 小时），汇总 1h 总量并保留每 10 秒区间内的精确 1 秒峰值速率。</li>
 * </ul>
 */
public final class RollingTrafficWindow {
    public static final int WINDOW_1M_SECONDS = 60;
    public static final int WINDOW_5M_SECONDS = 300;
    public static final int WINDOW_1H_SECONDS = 3600;

    private static final int SEC_SLOTS = 300;
    private static final int TEN_SEC_STEP = 10;
    private static final int TEN_SEC_SLOTS = 360;

    /**
     * 单个时间窗（1m / 5m / 1h）的只读统计快照。
     */
    public record WindowSnapshot(
            int windowSeconds,
            long elapsedSeconds,
            long s2cRaw,
            long s2cWire,
            long s2cPackets,
            long s2cFrames,
            long c2sRaw,
            long c2sWire,
            long c2sPackets,
            long peakWireBytesPerSec,
            long peakPacketsPerSec,
            long s2cCacheHits,
            long s2cCacheHitBytes,
            long s2cCacheCandidates,
            long s2cCacheCandidateBytes,
            long s2cCacheEvictions
    ) {
        public WindowSnapshot(
                int windowSeconds,
                long elapsedSeconds,
                long s2cRaw,
                long s2cWire,
                long s2cPackets,
                long s2cFrames,
                long c2sRaw,
                long c2sWire,
                long c2sPackets,
                long peakWireBytesPerSec,
                long peakPacketsPerSec
        ) {
            this(windowSeconds, elapsedSeconds, s2cRaw, s2cWire, s2cPackets, s2cFrames,
                    c2sRaw, c2sWire, c2sPackets, peakWireBytesPerSec, peakPacketsPerSec,
                    0L, 0L, 0L, 0L, 0L);
        }

        public WindowSnapshot(
                int windowSeconds,
                long elapsedSeconds,
                long s2cRaw,
                long s2cWire,
                long s2cPackets,
                long s2cFrames,
                long c2sRaw,
                long c2sWire,
                long c2sPackets,
                long peakWireBytesPerSec,
                long peakPacketsPerSec,
                long s2cCacheHits,
                long s2cCacheHitBytes
        ) {
            this(windowSeconds, elapsedSeconds, s2cRaw, s2cWire, s2cPackets, s2cFrames,
                    c2sRaw, c2sWire, c2sPackets, peakWireBytesPerSec, peakPacketsPerSec,
                    s2cCacheHits, s2cCacheHitBytes, 0L, 0L, 0L);
        }

        public long totalRaw() {
            return s2cRaw + c2sRaw;
        }

        public long totalWire() {
            return s2cWire + c2sWire;
        }

        public long totalPackets() {
            return s2cPackets + c2sPackets;
        }

        public double avgWireBytesPerSec() {
            return elapsedSeconds > 0 ? (double) totalWire() / elapsedSeconds : 0.0;
        }

        public double avgPacketsPerSec() {
            return elapsedSeconds > 0 ? (double) totalPackets() / elapsedSeconds : 0.0;
        }

        /**
         * 压缩后体积占比（wire / raw * 100%）。
         */
        public double compressionRatioPct() {
            long raw = totalRaw();
            return raw > 0 ? (double) totalWire() * 100.0 / raw : 0.0;
        }

        /**
         * 流量节省比例（(1 - wire / raw) * 100%）。
         */
        public double savePct() {
            long raw = totalRaw();
            return raw > 0 ? (1.0 - (double) totalWire() / raw) * 100.0 : 0.0;
        }

        public double avgPacketsPerFrame() {
            return s2cFrames > 0 ? (double) s2cPackets / s2cFrames : 0.0;
        }

        /**
         * S2C 会话缓存字节占全量原始下行比例（{@code s2cCacheHitBytes / s2cRaw * 100%}）。
         */
        public double s2cCacheHitRatePct() {
            return s2cRaw > 0 ? (double) s2cCacheHitBytes * 100.0 / s2cRaw : 0.0;
        }

        /**
         * S2C 会话缓存候选命中率（{@code s2cCacheHitBytes / s2cCacheCandidateBytes * 100%}）。
         */
        public double s2cCandidateHitRatePct() {
            return s2cCacheCandidateBytes > 0 ? (double) s2cCacheHitBytes * 100.0 / s2cCacheCandidateBytes : 0.0;
        }
    }

    // 第 1 层：1 秒精度环形缓冲（300 秒）
    private final long[] secEpoch = new long[SEC_SLOTS];
    private final long[] secS2cRaw = new long[SEC_SLOTS];
    private final long[] secS2cWire = new long[SEC_SLOTS];
    private final long[] secS2cPackets = new long[SEC_SLOTS];
    private final long[] secS2cFrames = new long[SEC_SLOTS];
    private final long[] secS2cCacheHits = new long[SEC_SLOTS];
    private final long[] secS2cCacheHitBytes = new long[SEC_SLOTS];
    private final long[] secS2cCacheCandidates = new long[SEC_SLOTS];
    private final long[] secS2cCacheCandidateBytes = new long[SEC_SLOTS];
    private final long[] secS2cCacheEvictions = new long[SEC_SLOTS];
    private final long[] secC2sRaw = new long[SEC_SLOTS];
    private final long[] secC2sWire = new long[SEC_SLOTS];
    private final long[] secC2sPackets = new long[SEC_SLOTS];

    // 第 2 层：10 秒精度环形缓冲（3600 秒 = 1 小时），保留精确 1 秒峰值
    private final long[] tenBucketId = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cRaw = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cWire = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cPackets = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cFrames = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cCacheHits = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cCacheHitBytes = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cCacheCandidates = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cCacheCandidateBytes = new long[TEN_SEC_SLOTS];
    private final long[] tenS2cCacheEvictions = new long[TEN_SEC_SLOTS];
    private final long[] tenC2sRaw = new long[TEN_SEC_SLOTS];
    private final long[] tenC2sWire = new long[TEN_SEC_SLOTS];
    private final long[] tenC2sPackets = new long[TEN_SEC_SLOTS];
    private final long[] tenPeakWirePerSec = new long[TEN_SEC_SLOTS];
    private final long[] tenPeakPacketsPerSec = new long[TEN_SEC_SLOTS];

    private long firstRecordSec = Long.MIN_VALUE;
    private long lastRecordSec = Long.MIN_VALUE;

    public RollingTrafficWindow() {
        Arrays.fill(secEpoch, Long.MIN_VALUE);
        Arrays.fill(tenBucketId, Long.MIN_VALUE);
    }

    public synchronized void recordS2c(long epochSec, long rawBytes, long wireBytes, int packets, int frames) {
        if (rawBytes <= 0 && wireBytes <= 0 && packets <= 0 && frames <= 0) {
            return;
        }
        long r = Math.max(0L, rawBytes);
        long w = Math.max(0L, wireBytes);
        long p = Math.max(0L, packets);
        long f = Math.max(0L, frames);

        markTimestamp(epochSec);
        int sIdx = prepareSecSlot(epochSec);
        secS2cRaw[sIdx] += r;
        secS2cWire[sIdx] += w;
        secS2cPackets[sIdx] += p;
        secS2cFrames[sIdx] += f;

        long curSecWire = secS2cWire[sIdx] + secC2sWire[sIdx];
        long curSecPkts = secS2cPackets[sIdx] + secC2sPackets[sIdx];

        int tIdx = prepareTenSlot(epochSec);
        tenS2cRaw[tIdx] += r;
        tenS2cWire[tIdx] += w;
        tenS2cPackets[tIdx] += p;
        tenS2cFrames[tIdx] += f;
        if (curSecWire > tenPeakWirePerSec[tIdx]) {
            tenPeakWirePerSec[tIdx] = curSecWire;
        }
        if (curSecPkts > tenPeakPacketsPerSec[tIdx]) {
            tenPeakPacketsPerSec[tIdx] = curSecPkts;
        }
    }

    public synchronized void recordS2cCacheEvent(
            long epochSec,
            long rawBytes,
            boolean hit,
            boolean store,
            int evictedCount,
            boolean largeCandidate
    ) {
        if (rawBytes <= 0 && evictedCount <= 0) {
            return;
        }
        boolean isCandidate = largeCandidate || hit || store;
        long bytes = Math.max(0L, rawBytes);
        long evictions = Math.max(0L, evictedCount);

        markTimestamp(epochSec);
        int sIdx = prepareSecSlot(epochSec);
        int tIdx = prepareTenSlot(epochSec);

        if (isCandidate && bytes > 0) {
            secS2cCacheCandidates[sIdx] += 1L;
            secS2cCacheCandidateBytes[sIdx] += bytes;
            tenS2cCacheCandidates[tIdx] += 1L;
            tenS2cCacheCandidateBytes[tIdx] += bytes;
        }
        if (hit && bytes > 0) {
            secS2cCacheHits[sIdx] += 1L;
            secS2cCacheHitBytes[sIdx] += bytes;
            tenS2cCacheHits[tIdx] += 1L;
            tenS2cCacheHitBytes[tIdx] += bytes;
        }
        if (evictions > 0) {
            secS2cCacheEvictions[sIdx] += evictions;
            tenS2cCacheEvictions[tIdx] += evictions;
        }
    }

    public synchronized void recordS2cCacheHit(long epochSec, long rawBytes) {
        if (rawBytes <= 0) {
            return;
        }
        recordS2cCacheEvent(epochSec, rawBytes, true, false, 0, true);
    }

    public synchronized void recordC2s(long epochSec, long rawBytes, long wireBytes, int packets) {
        if (rawBytes <= 0 && wireBytes <= 0 && packets <= 0) {
            return;
        }
        long r = Math.max(0L, rawBytes);
        long w = Math.max(0L, wireBytes);
        long p = Math.max(0L, packets);

        markTimestamp(epochSec);
        int sIdx = prepareSecSlot(epochSec);
        secC2sRaw[sIdx] += r;
        secC2sWire[sIdx] += w;
        secC2sPackets[sIdx] += p;

        long curSecWire = secS2cWire[sIdx] + secC2sWire[sIdx];
        long curSecPkts = secS2cPackets[sIdx] + secC2sPackets[sIdx];

        int tIdx = prepareTenSlot(epochSec);
        tenC2sRaw[tIdx] += r;
        tenC2sWire[tIdx] += w;
        tenC2sPackets[tIdx] += p;
        if (curSecWire > tenPeakWirePerSec[tIdx]) {
            tenPeakWirePerSec[tIdx] = curSecWire;
        }
        if (curSecPkts > tenPeakPacketsPerSec[tIdx]) {
            tenPeakPacketsPerSec[tIdx] = curSecPkts;
        }
    }

    public synchronized WindowSnapshot snapshot(int windowSeconds, long nowSec) {
        if (windowSeconds <= 0) {
            throw new IllegalArgumentException("windowSeconds must be positive: " + windowSeconds);
        }
        if (firstRecordSec == Long.MIN_VALUE) {
            return new WindowSnapshot(windowSeconds, 0L, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        }
        if (windowSeconds <= SEC_SLOTS) {
            return snapshotSecondsLayer(windowSeconds, nowSec);
        }
        return snapshotTenSecondsLayer(Math.min(windowSeconds, WINDOW_1H_SECONDS), nowSec);
    }

    public synchronized long lastRecordSec() {
        return lastRecordSec;
    }

    private WindowSnapshot snapshotSecondsLayer(int windowSeconds, long nowSec) {
        long minSec = nowSec - windowSeconds + 1L;
        long s2cRaw = 0, s2cWire = 0, s2cPkts = 0, s2cFrames = 0;
        long s2cCacheHits = 0, s2cCacheHitBytes = 0;
        long s2cCacheCandidates = 0, s2cCacheCandidateBytes = 0, s2cCacheEvictions = 0;
        long c2sRaw = 0, c2sWire = 0, c2sPkts = 0;
        long peakWire = 0, peakPkts = 0;

        for (int i = 0; i < SEC_SLOTS; i++) {
            long ts = secEpoch[i];
            if (ts >= minSec && ts <= nowSec) {
                s2cRaw += secS2cRaw[i];
                s2cWire += secS2cWire[i];
                s2cPkts += secS2cPackets[i];
                s2cFrames += secS2cFrames[i];
                s2cCacheHits += secS2cCacheHits[i];
                s2cCacheHitBytes += secS2cCacheHitBytes[i];
                s2cCacheCandidates += secS2cCacheCandidates[i];
                s2cCacheCandidateBytes += secS2cCacheCandidateBytes[i];
                s2cCacheEvictions += secS2cCacheEvictions[i];
                c2sRaw += secC2sRaw[i];
                c2sWire += secC2sWire[i];
                c2sPkts += secC2sPackets[i];

                long w = secS2cWire[i] + secC2sWire[i];
                long p = secS2cPackets[i] + secC2sPackets[i];
                if (w > peakWire) peakWire = w;
                if (p > peakPkts) peakPkts = p;
            }
        }

        long activeSince = Math.max(firstRecordSec, minSec);
        long elapsed = nowSec < activeSince ? 0L : Math.max(1L, Math.min(windowSeconds, nowSec - activeSince + 1L));
        return new WindowSnapshot(windowSeconds, elapsed, s2cRaw, s2cWire, s2cPkts, s2cFrames,
                c2sRaw, c2sWire, c2sPkts, peakWire, peakPkts,
                s2cCacheHits, s2cCacheHitBytes, s2cCacheCandidates, s2cCacheCandidateBytes, s2cCacheEvictions);
    }

    private WindowSnapshot snapshotTenSecondsLayer(int windowSeconds, long nowSec) {
        long curBucket = Math.floorDiv(nowSec, TEN_SEC_STEP);
        long bucketCount = Math.max(1L, (windowSeconds + TEN_SEC_STEP - 1L) / TEN_SEC_STEP);
        long minBucket = curBucket - bucketCount + 1L;

        long s2cRaw = 0, s2cWire = 0, s2cPkts = 0, s2cFrames = 0;
        long s2cCacheHits = 0, s2cCacheHitBytes = 0;
        long s2cCacheCandidates = 0, s2cCacheCandidateBytes = 0, s2cCacheEvictions = 0;
        long c2sRaw = 0, c2sWire = 0, c2sPkts = 0;
        long peakWire = 0, peakPkts = 0;

        for (int i = 0; i < TEN_SEC_SLOTS; i++) {
            long b = tenBucketId[i];
            if (b >= minBucket && b <= curBucket) {
                s2cRaw += tenS2cRaw[i];
                s2cWire += tenS2cWire[i];
                s2cPkts += tenS2cPackets[i];
                s2cFrames += tenS2cFrames[i];
                s2cCacheHits += tenS2cCacheHits[i];
                s2cCacheHitBytes += tenS2cCacheHitBytes[i];
                s2cCacheCandidates += tenS2cCacheCandidates[i];
                s2cCacheCandidateBytes += tenS2cCacheCandidateBytes[i];
                s2cCacheEvictions += tenS2cCacheEvictions[i];
                c2sRaw += tenC2sRaw[i];
                c2sWire += tenC2sWire[i];
                c2sPkts += tenC2sPackets[i];

                if (tenPeakWirePerSec[i] > peakWire) peakWire = tenPeakWirePerSec[i];
                if (tenPeakPacketsPerSec[i] > peakPkts) peakPkts = tenPeakPacketsPerSec[i];
            }
        }

        long windowStartSec = nowSec - windowSeconds + 1L;
        long activeSince = Math.max(firstRecordSec, windowStartSec);
        long elapsed = nowSec < activeSince ? 0L : Math.max(1L, Math.min(windowSeconds, nowSec - activeSince + 1L));
        return new WindowSnapshot(windowSeconds, elapsed, s2cRaw, s2cWire, s2cPkts, s2cFrames,
                c2sRaw, c2sWire, c2sPkts, peakWire, peakPkts,
                s2cCacheHits, s2cCacheHitBytes, s2cCacheCandidates, s2cCacheCandidateBytes, s2cCacheEvictions);
    }

    private void markTimestamp(long epochSec) {
        if (firstRecordSec == Long.MIN_VALUE || epochSec < firstRecordSec) {
            firstRecordSec = epochSec;
        }
        if (epochSec > lastRecordSec) {
            lastRecordSec = epochSec;
        }
    }

    private int prepareSecSlot(long epochSec) {
        int idx = Math.floorMod(epochSec, SEC_SLOTS);
        if (secEpoch[idx] != epochSec) {
            secEpoch[idx] = epochSec;
            secS2cRaw[idx] = 0;
            secS2cWire[idx] = 0;
            secS2cPackets[idx] = 0;
            secS2cFrames[idx] = 0;
            secS2cCacheHits[idx] = 0;
            secS2cCacheHitBytes[idx] = 0;
            secS2cCacheCandidates[idx] = 0;
            secS2cCacheCandidateBytes[idx] = 0;
            secS2cCacheEvictions[idx] = 0;
            secC2sRaw[idx] = 0;
            secC2sWire[idx] = 0;
            secC2sPackets[idx] = 0;
        }
        return idx;
    }

    private int prepareTenSlot(long epochSec) {
        long bucket = Math.floorDiv(epochSec, TEN_SEC_STEP);
        int idx = Math.floorMod(bucket, TEN_SEC_SLOTS);
        if (tenBucketId[idx] != bucket) {
            tenBucketId[idx] = bucket;
            tenS2cRaw[idx] = 0;
            tenS2cWire[idx] = 0;
            tenS2cPackets[idx] = 0;
            tenS2cFrames[idx] = 0;
            tenS2cCacheHits[idx] = 0;
            tenS2cCacheHitBytes[idx] = 0;
            tenS2cCacheCandidates[idx] = 0;
            tenS2cCacheCandidateBytes[idx] = 0;
            tenS2cCacheEvictions[idx] = 0;
            tenC2sRaw[idx] = 0;
            tenC2sWire[idx] = 0;
            tenC2sPackets[idx] = 0;
            tenPeakWirePerSec[idx] = 0;
            tenPeakPacketsPerSec[idx] = 0;
        }
        return idx;
    }
}
