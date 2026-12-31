package pwt.netopt.velocity.stats;

import org.slf4j.Logger;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

/**
 * 线程安全、低竞争的内存流量聚合器：
 * <ul>
 *   <li>小时级聚合批量刷新至 {@link SqliteTrafficStorage}；</li>
 *   <li>内置服务器整体与玩家级的 {@link RollingTrafficWindow}，支持实时查询 {@code 1m / 5m / 1h} 流量消耗、包数、平均速率、峰值速率、压缩率与 S2C 缓存命中率。</li>
 * </ul>
 */
public final class TrafficAggregator {
    public record LiveWindowSummary(
            RollingTrafficWindow.WindowSnapshot m1,
            RollingTrafficWindow.WindowSnapshot m5,
            RollingTrafficWindow.WindowSnapshot h1
    ) {}

    public record FlushResult(
            boolean success,
            int flushedRows,
            int pendingRows,
            String errorMessage
    ) {}

    private final SqliteTrafficStorage storage;
    private final Logger logger;
    private final LongSupplier clockSeconds;
    private final ConcurrentHashMap<TrafficKey, TrafficCounters> trafficMap = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<OnlineKey, OnlineCounters> onlineMap = new ConcurrentHashMap<>();
    private final RollingTrafficWindow serverWindow = new RollingTrafficWindow();
    private final ConcurrentHashMap<String, RollingTrafficWindow> playerWindows = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> lastPlayerProtocolMode = new ConcurrentHashMap<>();

    // P2 事务化刷盘重试缓冲区：由 flushLock 串行保护，仅在 SQLite commit 成功后清空
    private final Object flushLock = new Object();
    private final Map<TrafficKey, PendingTrafficDelta> pendingTraffic = new LinkedHashMap<>();
    private final Map<OnlineKey, PendingOnlineDelta> pendingOnline = new LinkedHashMap<>();
    private final AtomicLong failedFlushCount = new AtomicLong();
    private volatile int pendingFlushRowCount;

    public TrafficAggregator(SqliteTrafficStorage storage, Logger logger) {
        this(storage, logger, () -> Instant.now().getEpochSecond());
    }

    public TrafficAggregator(SqliteTrafficStorage storage, Logger logger, LongSupplier clockSeconds) {
        this.storage = storage;
        this.logger = logger;
        this.clockSeconds = clockSeconds;
    }

    public static long currentHourTs() {
        long now = Instant.now().getEpochSecond();
        return now - (now % 3600L);
    }

    private long nowHourTs(long nowSec) {
        return nowSec - Math.floorMod(nowSec, 3600L);
    }

    public void recordS2c(String serverName, String playerUuid, String playerName,
                          String protocolMode, long rawBytes, long wireBytes, int packets, int frames) {
        long nowSec = clockSeconds.getAsLong();
        TrafficKey key = new TrafficKey(nowHourTs(nowSec), safe(serverName), playerUuid, protocolMode);
        TrafficCounters c = trafficMap.computeIfAbsent(key, k -> new TrafficCounters(playerName));
        c.playerName = playerName;
        if (rawBytes > 0) c.s2cRaw.add(rawBytes);
        if (wireBytes > 0) c.s2cWire.add(wireBytes);
        if (packets > 0) c.s2cPackets.add(packets);
        if (frames > 0) c.s2cFrames.add(frames);

        serverWindow.recordS2c(nowSec, rawBytes, wireBytes, packets, frames);
        if (playerUuid != null && !playerUuid.isBlank()) {
            rememberProtocolMode(playerUuid, protocolMode);
            playerWindows.computeIfAbsent(playerUuid, k -> new RollingTrafficWindow())
                    .recordS2c(nowSec, rawBytes, wireBytes, packets, frames);
        }
    }

    public void recordS2cCacheEvent(
            String serverName,
            String playerUuid,
            String playerName,
            String protocolMode,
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

        long nowSec = clockSeconds.getAsLong();
        TrafficKey key = new TrafficKey(nowHourTs(nowSec), safe(serverName), playerUuid, protocolMode);
        TrafficCounters c = trafficMap.computeIfAbsent(key, k -> new TrafficCounters(playerName));
        c.playerName = playerName;
        if (isCandidate && bytes > 0) {
            c.s2cCacheCandidates.increment();
            c.s2cCacheCandidateBytes.add(bytes);
        }
        if (hit && bytes > 0) {
            c.s2cCacheHits.increment();
            c.s2cCacheHitBytes.add(bytes);
        }
        if (evictions > 0) {
            c.s2cCacheEvictions.add(evictions);
        }

        serverWindow.recordS2cCacheEvent(nowSec, bytes, hit, store, (int) evictions, largeCandidate);
        if (playerUuid != null && !playerUuid.isBlank()) {
            playerWindows.computeIfAbsent(playerUuid, k -> new RollingTrafficWindow())
                    .recordS2cCacheEvent(nowSec, bytes, hit, store, (int) evictions, largeCandidate);
        }
    }

    public void recordS2cCacheHit(String serverName, String playerUuid, String playerName,
                                  String protocolMode, long rawBytes) {
        if (rawBytes <= 0) {
            return;
        }
        recordS2cCacheEvent(serverName, playerUuid, playerName, protocolMode, rawBytes, true, false, 0, true);
    }

    public void recordC2s(String serverName, String playerUuid, String playerName,
                          String protocolMode, long rawBytes, long wireBytes, int packets) {
        long nowSec = clockSeconds.getAsLong();
        TrafficKey key = new TrafficKey(nowHourTs(nowSec), safe(serverName), playerUuid, protocolMode);
        TrafficCounters c = trafficMap.computeIfAbsent(key, k -> new TrafficCounters(playerName));
        c.playerName = playerName;
        if (rawBytes > 0) c.c2sRaw.add(rawBytes);
        if (wireBytes > 0) c.c2sWire.add(wireBytes);
        if (packets > 0) c.c2sPackets.add(packets);

        serverWindow.recordC2s(nowSec, rawBytes, wireBytes, packets);
        if (playerUuid != null && !playerUuid.isBlank()) {
            rememberProtocolMode(playerUuid, protocolMode);
            playerWindows.computeIfAbsent(playerUuid, k -> new RollingTrafficWindow())
                    .recordC2s(nowSec, rawBytes, wireBytes, packets);
        }
    }

    /**
     * 按（小时、子服、玩家 UUID、协议模式）记录在线时长。
     */
    public void recordOnlineSeconds(String serverName, String playerUuid, String playerName,
                                    String protocolMode, long seconds) {
        if (seconds <= 0) return;
        String normalizedMode = normalizeProtocolMode(protocolMode);
        if (playerUuid != null && !playerUuid.isBlank()
                && !SqliteTrafficStorage.LEGACY_MIXED_MODE.equals(normalizedMode)) {
            lastPlayerProtocolMode.put(playerUuid, normalizedMode);
        }
        long nowSec = clockSeconds.getAsLong();
        OnlineKey key = new OnlineKey(nowHourTs(nowSec), safe(serverName), playerUuid, normalizedMode);
        OnlineCounters c = onlineMap.computeIfAbsent(key, k -> new OnlineCounters(playerName));
        c.playerName = playerName;
        c.activeSec.add(seconds);
    }

    /**
     * 兼容旧版 4 参调用：优先沿用该玩家最近记录的协议模式；若无法确认归属则记为 {@code LEGACY_MIXED} 避免污染速率对比。
     */
    public void recordOnlineSeconds(String serverName, String playerUuid, String playerName, long seconds) {
        String inferredMode = (playerUuid != null && !playerUuid.isBlank())
                ? lastPlayerProtocolMode.getOrDefault(playerUuid, SqliteTrafficStorage.LEGACY_MIXED_MODE)
                : SqliteTrafficStorage.LEGACY_MIXED_MODE;
        recordOnlineSeconds(serverName, playerUuid, playerName, inferredMode, seconds);
    }

    private void rememberProtocolMode(String playerUuid, String protocolMode) {
        String normalized = normalizeProtocolMode(protocolMode);
        if (!SqliteTrafficStorage.LEGACY_MIXED_MODE.equals(normalized)) {
            lastPlayerProtocolMode.put(playerUuid, normalized);
        }
    }

    private static String normalizeProtocolMode(String protocolMode) {
        return (protocolMode == null || protocolMode.isBlank())
                ? SqliteTrafficStorage.LEGACY_MIXED_MODE
                : protocolMode;
    }

    /**
     * 获取服务器整体的实时 {@code 1m / 5m / 1h} 统计快照。
     */
    public LiveWindowSummary serverLiveSummary() {
        long nowSec = clockSeconds.getAsLong();
        return new LiveWindowSummary(
                serverWindow.snapshot(RollingTrafficWindow.WINDOW_1M_SECONDS, nowSec),
                serverWindow.snapshot(RollingTrafficWindow.WINDOW_5M_SECONDS, nowSec),
                serverWindow.snapshot(RollingTrafficWindow.WINDOW_1H_SECONDS, nowSec)
        );
    }

    /**
     * 获取指定玩家（按 UUID）的实时 {@code 1m / 5m / 1h} 统计快照。
     */
    public LiveWindowSummary playerLiveSummary(String playerUuid) {
        long nowSec = clockSeconds.getAsLong();
        RollingTrafficWindow w = playerUuid != null ? playerWindows.get(playerUuid) : null;
        if (w == null) {
            return new LiveWindowSummary(
                    new RollingTrafficWindow.WindowSnapshot(RollingTrafficWindow.WINDOW_1M_SECONDS, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
                    new RollingTrafficWindow.WindowSnapshot(RollingTrafficWindow.WINDOW_5M_SECONDS, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
                    new RollingTrafficWindow.WindowSnapshot(RollingTrafficWindow.WINDOW_1H_SECONDS, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
            );
        }
        return new LiveWindowSummary(
                w.snapshot(RollingTrafficWindow.WINDOW_1M_SECONDS, nowSec),
                w.snapshot(RollingTrafficWindow.WINDOW_5M_SECONDS, nowSec),
                w.snapshot(RollingTrafficWindow.WINDOW_1H_SECONDS, nowSec)
        );
    }

    public long failedFlushCount() {
        return failedFlushCount.get();
    }

    public int pendingFlushRowCount() {
        return pendingFlushRowCount;
    }

    public FlushResult flushToDatabase() {
        synchronized (flushLock) {
            long nowSec = clockSeconds.getAsLong();
            long curHour = nowHourTs(nowSec);
            pruneStalePlayerWindows(nowSec);

            // Step 1: 原子抽干各计数器并累加至待提交缓冲区（即使本次 SQLite 写入失败也不会丢数据）
            for (Map.Entry<TrafficKey, TrafficCounters> e : trafficMap.entrySet()) {
                TrafficKey k = e.getKey();
                TrafficCounters c = e.getValue();
                long s2cRaw = c.s2cRaw.sumThenReset();
                long s2cWire = c.s2cWire.sumThenReset();
                long s2cPkts = c.s2cPackets.sumThenReset();
                long s2cFrames = c.s2cFrames.sumThenReset();
                long s2cCacheHits = c.s2cCacheHits.sumThenReset();
                long s2cCacheHitBytes = c.s2cCacheHitBytes.sumThenReset();
                long s2cCacheCandidates = c.s2cCacheCandidates.sumThenReset();
                long s2cCacheCandidateBytes = c.s2cCacheCandidateBytes.sumThenReset();
                long s2cCacheEvictions = c.s2cCacheEvictions.sumThenReset();
                long c2sRaw = c.c2sRaw.sumThenReset();
                long c2sWire = c.c2sWire.sumThenReset();
                long c2sPkts = c.c2sPackets.sumThenReset();
                if (s2cRaw == 0 && s2cWire == 0 && s2cPkts == 0 && s2cFrames == 0
                        && s2cCacheHits == 0 && s2cCacheHitBytes == 0
                        && s2cCacheCandidates == 0 && s2cCacheCandidateBytes == 0 && s2cCacheEvictions == 0
                        && c2sRaw == 0 && c2sWire == 0 && c2sPkts == 0) {
                    if (k.hourTs() < curHour) {
                        trafficMap.remove(k, c);
                    }
                    continue;
                }
                PendingTrafficDelta delta = pendingTraffic.computeIfAbsent(k, ignored -> new PendingTrafficDelta(c.playerName));
                delta.accumulate(
                        c.playerName,
                        s2cRaw, s2cWire, s2cPkts, s2cFrames,
                        s2cCacheHits, s2cCacheHitBytes,
                        s2cCacheCandidates, s2cCacheCandidateBytes, s2cCacheEvictions,
                        c2sRaw, c2sWire, c2sPkts
                );
            }

            for (Map.Entry<OnlineKey, OnlineCounters> e : onlineMap.entrySet()) {
                OnlineKey k = e.getKey();
                OnlineCounters c = e.getValue();
                long sec = c.activeSec.sumThenReset();
                if (sec == 0) {
                    if (k.hourTs() < curHour) {
                        onlineMap.remove(k, c);
                    }
                    continue;
                }
                PendingOnlineDelta delta = pendingOnline.computeIfAbsent(k, ignored -> new PendingOnlineDelta(c.playerName));
                delta.accumulate(c.playerName, sec);
            }

            pendingFlushRowCount = pendingTraffic.size() + pendingOnline.size();
            if (pendingTraffic.isEmpty() && pendingOnline.isEmpty()) {
                return new FlushResult(true, 0, 0, null);
            }

            // Step 2: 从待提交缓冲区生成批次快照
            List<SqliteTrafficStorage.TrafficRow> trafficRows = new ArrayList<>(pendingTraffic.size());
            for (Map.Entry<TrafficKey, PendingTrafficDelta> e : pendingTraffic.entrySet()) {
                TrafficKey k = e.getKey();
                PendingTrafficDelta d = e.getValue();
                trafficRows.add(new SqliteTrafficStorage.TrafficRow(
                        k.hourTs(), k.serverName(), k.playerUuid(), k.protocolMode(), d.playerName,
                        d.s2cRaw, d.s2cWire, d.s2cPackets, d.s2cFrames,
                        d.s2cCacheHits, d.s2cCacheHitBytes,
                        d.s2cCacheCandidates, d.s2cCacheCandidateBytes, d.s2cCacheEvictions,
                        d.c2sRaw, d.c2sWire, d.c2sPackets
                ));
            }

            List<SqliteTrafficStorage.OnlineRow> onlineRows = new ArrayList<>(pendingOnline.size());
            for (Map.Entry<OnlineKey, PendingOnlineDelta> e : pendingOnline.entrySet()) {
                OnlineKey k = e.getKey();
                PendingOnlineDelta d = e.getValue();
                onlineRows.add(new SqliteTrafficStorage.OnlineRow(
                        k.hourTs(), k.serverName(), k.playerUuid(), k.protocolMode(), d.playerName, d.activeSec
                ));
            }

            int totalRows = trafficRows.size() + onlineRows.size();
            // Step 3: 仅在 SQLite 事务提交成功后清空 pending 缓冲区；失败时保留待下次重试并明确反馈状态
            try {
                storage.batchUpsert(trafficRows, onlineRows);
                pendingTraffic.clear();
                pendingOnline.clear();
                pendingFlushRowCount = 0;
                return new FlushResult(true, totalRows, 0, null);
            } catch (SQLException e) {
                failedFlushCount.incrementAndGet();
                pendingFlushRowCount = pendingTraffic.size() + pendingOnline.size();
                logger.error("[pwt-netopt] 刷新流量统计到 SQLite 失败（当前待重传积压 {} 条，将在下次刷盘自动重试）",
                        pendingFlushRowCount, e);
                return new FlushResult(false, 0, pendingFlushRowCount, e.getMessage());
            }
        }
    }

    private void pruneStalePlayerWindows(long nowSec) {
        long staleBefore = nowSec - RollingTrafficWindow.WINDOW_1H_SECONDS - 60L;
        for (Map.Entry<String, RollingTrafficWindow> entry : playerWindows.entrySet()) {
            long last = entry.getValue().lastRecordSec();
            if (last != Long.MIN_VALUE && last < staleBefore) {
                if (playerWindows.remove(entry.getKey(), entry.getValue())) {
                    lastPlayerProtocolMode.remove(entry.getKey());
                }
            }
        }
    }

    private static String safe(String s) {
        return (s == null || s.isBlank()) ? "unknown" : s;
    }

    private record TrafficKey(long hourTs, String serverName, String playerUuid, String protocolMode) {}
    private record OnlineKey(long hourTs, String serverName, String playerUuid, String protocolMode) {}

    private static final class TrafficCounters {
        volatile String playerName;
        final LongAdder s2cRaw = new LongAdder();
        final LongAdder s2cWire = new LongAdder();
        final LongAdder s2cPackets = new LongAdder();
        final LongAdder s2cFrames = new LongAdder();
        final LongAdder s2cCacheHits = new LongAdder();
        final LongAdder s2cCacheHitBytes = new LongAdder();
        final LongAdder s2cCacheCandidates = new LongAdder();
        final LongAdder s2cCacheCandidateBytes = new LongAdder();
        final LongAdder s2cCacheEvictions = new LongAdder();
        final LongAdder c2sRaw = new LongAdder();
        final LongAdder c2sWire = new LongAdder();
        final LongAdder c2sPackets = new LongAdder();

        TrafficCounters(String playerName) {
            this.playerName = playerName;
        }
    }

    private static final class PendingTrafficDelta {
        String playerName;
        long s2cRaw;
        long s2cWire;
        long s2cPackets;
        long s2cFrames;
        long s2cCacheHits;
        long s2cCacheHitBytes;
        long s2cCacheCandidates;
        long s2cCacheCandidateBytes;
        long s2cCacheEvictions;
        long c2sRaw;
        long c2sWire;
        long c2sPackets;

        PendingTrafficDelta(String playerName) {
            this.playerName = playerName;
        }

        void accumulate(
                String playerName,
                long s2cRaw, long s2cWire, long s2cPackets, long s2cFrames,
                long s2cCacheHits, long s2cCacheHitBytes,
                long s2cCacheCandidates, long s2cCacheCandidateBytes, long s2cCacheEvictions,
                long c2sRaw, long c2sWire, long c2sPackets
        ) {
            if (playerName != null && !playerName.isBlank()) {
                this.playerName = playerName;
            }
            this.s2cRaw += s2cRaw;
            this.s2cWire += s2cWire;
            this.s2cPackets += s2cPackets;
            this.s2cFrames += s2cFrames;
            this.s2cCacheHits += s2cCacheHits;
            this.s2cCacheHitBytes += s2cCacheHitBytes;
            this.s2cCacheCandidates += s2cCacheCandidates;
            this.s2cCacheCandidateBytes += s2cCacheCandidateBytes;
            this.s2cCacheEvictions += s2cCacheEvictions;
            this.c2sRaw += c2sRaw;
            this.c2sWire += c2sWire;
            this.c2sPackets += c2sPackets;
        }
    }

    private static final class OnlineCounters {
        volatile String playerName;
        final LongAdder activeSec = new LongAdder();

        OnlineCounters(String playerName) {
            this.playerName = playerName;
        }
    }

    private static final class PendingOnlineDelta {
        String playerName;
        long activeSec;

        PendingOnlineDelta(String playerName) {
            this.playerName = playerName;
        }

        void accumulate(String playerName, long activeSec) {
            if (playerName != null && !playerName.isBlank()) {
                this.playerName = playerName;
            }
            this.activeSec += activeSec;
        }
    }
}
