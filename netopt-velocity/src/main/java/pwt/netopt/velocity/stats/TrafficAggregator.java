package pwt.netopt.velocity.stats;

import org.slf4j.Logger;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * 线程安全、低竞争的内存流量聚合器，定时批量刷新至 {@link SqliteTrafficStorage}。
 */
public final class TrafficAggregator {
    private final SqliteTrafficStorage storage;
    private final Logger logger;
    private final ConcurrentHashMap<TrafficKey, TrafficCounters> trafficMap = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<OnlineKey, OnlineCounters> onlineMap = new ConcurrentHashMap<>();

    public TrafficAggregator(SqliteTrafficStorage storage, Logger logger) {
        this.storage = storage;
        this.logger = logger;
    }

    public static long currentHourTs() {
        long now = Instant.now().getEpochSecond();
        return now - (now % 3600L);
    }

    public void recordS2c(String serverName, String playerUuid, String playerName,
                          String protocolMode, long rawBytes, long wireBytes, int packets, int frames) {
        TrafficKey key = new TrafficKey(currentHourTs(), safe(serverName), playerUuid, protocolMode);
        TrafficCounters c = trafficMap.computeIfAbsent(key, k -> new TrafficCounters(playerName));
        c.playerName = playerName;
        if (rawBytes > 0) c.s2cRaw.add(rawBytes);
        if (wireBytes > 0) c.s2cWire.add(wireBytes);
        if (packets > 0) c.s2cPackets.add(packets);
        if (frames > 0) c.s2cFrames.add(frames);
    }

    public void recordC2s(String serverName, String playerUuid, String playerName,
                          String protocolMode, long rawBytes, long wireBytes, int packets) {
        TrafficKey key = new TrafficKey(currentHourTs(), safe(serverName), playerUuid, protocolMode);
        TrafficCounters c = trafficMap.computeIfAbsent(key, k -> new TrafficCounters(playerName));
        c.playerName = playerName;
        if (rawBytes > 0) c.c2sRaw.add(rawBytes);
        if (wireBytes > 0) c.c2sWire.add(wireBytes);
        if (packets > 0) c.c2sPackets.add(packets);
    }

    public void recordOnlineSeconds(String serverName, String playerUuid, String playerName, long seconds) {
        if (seconds <= 0) return;
        OnlineKey key = new OnlineKey(currentHourTs(), safe(serverName), playerUuid);
        OnlineCounters c = onlineMap.computeIfAbsent(key, k -> new OnlineCounters(playerName));
        c.playerName = playerName;
        c.activeSec.add(seconds);
    }

    public void flushToDatabase() {
        List<SqliteTrafficStorage.TrafficRow> trafficRows = new ArrayList<>();
        for (Map.Entry<TrafficKey, TrafficCounters> e : trafficMap.entrySet()) {
            TrafficKey k = e.getKey();
            TrafficCounters c = e.getValue();
            long s2cRaw = c.s2cRaw.sumThenReset();
            long s2cWire = c.s2cWire.sumThenReset();
            long s2cPkts = c.s2cPackets.sumThenReset();
            long s2cFrames = c.s2cFrames.sumThenReset();
            long c2sRaw = c.c2sRaw.sumThenReset();
            long c2sWire = c.c2sWire.sumThenReset();
            long c2sPkts = c.c2sPackets.sumThenReset();
            if (s2cRaw == 0 && s2cWire == 0 && s2cPkts == 0 && c2sRaw == 0 && c2sWire == 0 && c2sPkts == 0) {
                if (k.hourTs() < currentHourTs()) {
                    trafficMap.remove(k, c);
                }
                continue;
            }
            trafficRows.add(new SqliteTrafficStorage.TrafficRow(
                    k.hourTs(), k.serverName(), k.playerUuid(), k.protocolMode(), c.playerName,
                    s2cRaw, s2cWire, s2cPkts, s2cFrames, c2sRaw, c2sWire, c2sPkts
            ));
        }

        List<SqliteTrafficStorage.OnlineRow> onlineRows = new ArrayList<>();
        for (Map.Entry<OnlineKey, OnlineCounters> e : onlineMap.entrySet()) {
            OnlineKey k = e.getKey();
            OnlineCounters c = e.getValue();
            long sec = c.activeSec.sumThenReset();
            if (sec == 0) {
                if (k.hourTs() < currentHourTs()) {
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
