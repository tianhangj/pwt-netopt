package pwt.netopt.velocity.stats;

import org.slf4j.Logger;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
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

    private final SqliteTrafficStorage storage;
    private final Logger logger;
    private final LongSupplier clockSeconds;
    private final ConcurrentHashMap<TrafficKey, TrafficCounters> trafficMap = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<OnlineKey, OnlineCounters> onlineMap = new ConcurrentHashMap<>();
    private final RollingTrafficWindow serverWindow = new RollingTrafficWindow();
    private final ConcurrentHashMap<String, RollingTrafficWindow> playerWindows = new ConcurrentHashMap<>();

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
            playerWindows.computeIfAbsent(playerUuid, k -> new RollingTrafficWindow())
                    .recordS2c(nowSec, rawBytes, wireBytes, packets, frames);
        }
    }

    public void recordS2cCacheHit(String serverName, String playerUuid, String playerName,
                                  String protocolMode, long rawBytes) {
        if (rawBytes <= 0) {
            return;
        }
        long nowSec = clockSeconds.getAsLong();
        TrafficKey key = new TrafficKey(nowHourTs(nowSec), safe(serverName), playerUuid, protocolMode);
        TrafficCounters c = trafficMap.computeIfAbsent(key, k -> new TrafficCounters(playerName));
        c.playerName = playerName;
        c.s2cCacheHits.increment();
        c.s2cCacheHitBytes.add(rawBytes);

        serverWindow.recordS2cCacheHit(nowSec, rawBytes);
        if (playerUuid != null && !playerUuid.isBlank()) {
            playerWindows.computeIfAbsent(playerUuid, k -> new RollingTrafficWindow())
                    .recordS2cCacheHit(nowSec, rawBytes);
        }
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
            playerWindows.computeIfAbsent(playerUuid, k -> new RollingTrafficWindow())
                    .recordC2s(nowSec, rawBytes, wireBytes, packets);
        }
    }

    public void recordOnlineSeconds(String serverName, String playerUuid, String playerName, long seconds) {
        if (seconds <= 0) return;
        long nowSec = clockSeconds.getAsLong();
        OnlineKey key = new OnlineKey(nowHourTs(nowSec), safe(serverName), playerUuid);
        OnlineCounters c = onlineMap.computeIfAbsent(key, k -> new OnlineCounters(playerName));
        c.playerName = playerName;
        c.activeSec.add(seconds);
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

    public void flushToDatabase() {
        long nowSec = clockSeconds.getAsLong();
        long curHour = nowHourTs(nowSec);
        pruneStalePlayerWindows(nowSec);

        List<SqliteTrafficStorage.TrafficRow> trafficRows = new ArrayList<>();
        for (Map.Entry<TrafficKey, TrafficCounters> e : trafficMap.entrySet()) {
            TrafficKey k = e.getKey();
            TrafficCounters c = e.getValue();
            long s2cRaw = c.s2cRaw.sumThenReset();
            long s2cWire = c.s2cWire.sumThenReset();
            long s2cPkts = c.s2cPackets.sumThenReset();
            long s2cFrames = c.s2cFrames.sumThenReset();
            long s2cCacheHits = c.s2cCacheHits.sumThenReset();
            long s2cCacheHitBytes = c.s2cCacheHitBytes.sumThenReset();
            long c2sRaw = c.c2sRaw.sumThenReset();
            long c2sWire = c.c2sWire.sumThenReset();
            long c2sPkts = c.c2sPackets.sumThenReset();
            if (s2cRaw == 0 && s2cWire == 0 && s2cPkts == 0 && s2cCacheHits == 0 && s2cCacheHitBytes == 0
                    && c2sRaw == 0 && c2sWire == 0 && c2sPkts == 0) {
                if (k.hourTs() < curHour) {
                    trafficMap.remove(k, c);
                }
                continue;
            }
            trafficRows.add(new SqliteTrafficStorage.TrafficRow(
                    k.hourTs(), k.serverName(), k.playerUuid(), k.protocolMode(), c.playerName,
                    s2cRaw, s2cWire, s2cPkts, s2cFrames,
                    s2cCacheHits, s2cCacheHitBytes,
                    c2sRaw, c2sWire, c2sPkts
            ));
        }

        List<SqliteTrafficStorage.OnlineRow> onlineRows = new ArrayList<>();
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
            onlineRows.add(new SqliteTrafficStorage.OnlineRow(
                    k.hourTs(), k.serverName(), k.playerUuid(), c.playerName, sec
            ));
        }

        if (trafficRows.isEmpty() && onlineRows.isEmpty()) {
            return;
        }
        try {
            storage.batchUpsert(trafficRows, onlineRows);
        } catch (SQLException e) {
            logger.error("[pwt-netopt] 刷新流量统计到 SQLite 失败", e);
        }
    }

    private void pruneStalePlayerWindows(long nowSec) {
        long staleBefore = nowSec - RollingTrafficWindow.WINDOW_1H_SECONDS - 60L;
        for (Map.Entry<String, RollingTrafficWindow> entry : playerWindows.entrySet()) {
            long last = entry.getValue().lastRecordSec();
            if (last != Long.MIN_VALUE && last < staleBefore) {
                playerWindows.remove(entry.getKey(), entry.getValue());
            }
        }
    }

    private static String safe(String s) {
        return (s == null || s.isBlank()) ? "unknown" : s;
    }

    private record TrafficKey(long hourTs, String serverName, String playerUuid, String protocolMode) {}
    private record OnlineKey(long hourTs, String serverName, String playerUuid) {}

    private static final class TrafficCounters {
        volatile String playerName;
        final LongAdder s2cRaw = new LongAdder();
        final LongAdder s2cWire = new LongAdder();
        final LongAdder s2cPackets = new LongAdder();
        final LongAdder s2cFrames = new LongAdder();
        final LongAdder s2cCacheHits = new LongAdder();
        final LongAdder s2cCacheHitBytes = new LongAdder();
        final LongAdder c2sRaw = new LongAdder();
        final LongAdder c2sWire = new LongAdder();
        final LongAdder c2sPackets = new LongAdder();

        TrafficCounters(String playerName) {
            this.playerName = playerName;
        }
    }

    private static final class OnlineCounters {
        volatile String playerName;
        final LongAdder activeSec = new LongAdder();

        OnlineCounters(String playerName) {
            this.playerName = playerName;
        }
    }
}
