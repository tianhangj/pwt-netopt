package pwt.netopt.velocity.stats;

import org.slf4j.Logger;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 零 {@code PacketEvents} 依赖的轻量 SQLite (WAL) 流量统计存储层。
 * 直接记录 {@code NETOPT} 与 {@code VANILLA} 两种协议模式下的 Raw/Wire/Packets/Frames 与 S2C 会话缓存命中收益。
 */
public final class SqliteTrafficStorage implements AutoCloseable {
    private static final DateTimeFormatter HOUR_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:00").withZone(ZoneId.systemDefault());

    private final Path dbPath;
    private final Logger logger;
    private Connection connection;

    public SqliteTrafficStorage(Path dataDirectory, Logger logger) {
        this.dbPath = dataDirectory.resolve("traffic-stats.db");
        this.logger = logger;
    }

    public synchronized void init() throws SQLException, IOException {
        Files.createDirectories(dbPath.getParent());
        try {
            Class.forName("org.sqlite.JDBC");
        } catch (ClassNotFoundException e) {
            throw new SQLException("SQLite JDBC driver not found (请确认使用 shadowJar 打包且未 relocate org.sqlite)", e);
        }

        this.connection = DriverManager.getConnection("jdbc:sqlite:" + dbPath.toAbsolutePath());
        try (Statement st = connection.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL;");
            st.execute("PRAGMA synchronous=NORMAL;");
            st.execute("PRAGMA busy_timeout=5000;");

            st.execute("""
                CREATE TABLE IF NOT EXISTS hourly_player_traffic (
                    hour_ts             INTEGER NOT NULL,
                    server_name         TEXT    NOT NULL,
                    player_uuid         TEXT    NOT NULL,
                    protocol_mode       TEXT    NOT NULL,
                    player_name         TEXT    NOT NULL,
                    s2c_raw             INTEGER NOT NULL DEFAULT 0,
                    s2c_wire            INTEGER NOT NULL DEFAULT 0,
                    s2c_packets         INTEGER NOT NULL DEFAULT 0,
                    s2c_frames          INTEGER NOT NULL DEFAULT 0,
                    s2c_cache_hits      INTEGER NOT NULL DEFAULT 0,
                    s2c_cache_hit_bytes INTEGER NOT NULL DEFAULT 0,
                    c2s_raw             INTEGER NOT NULL DEFAULT 0,
                    c2s_wire            INTEGER NOT NULL DEFAULT 0,
                    c2s_packets         INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (hour_ts, server_name, player_uuid, protocol_mode)
                );
            """);

            // 兼容旧版 v1 数据库：平滑迁移新增的 S2C 会话缓存统计列
            migrateTrafficColumns(st);

            st.execute("""
                CREATE TABLE IF NOT EXISTS hourly_player_online (
                    hour_ts     INTEGER NOT NULL,
                    server_name TEXT    NOT NULL,
                    player_uuid TEXT    NOT NULL,
                    player_name TEXT    NOT NULL,
                    active_sec  INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (hour_ts, server_name, player_uuid)
                );
            """);

            st.execute("CREATE INDEX IF NOT EXISTS idx_nt_server_hour ON hourly_player_traffic (server_name, hour_ts);");
            st.execute("CREATE INDEX IF NOT EXISTS idx_nt_player_hour ON hourly_player_traffic (player_uuid, hour_ts);");
            st.execute("CREATE INDEX IF NOT EXISTS idx_nt_mode_hour ON hourly_player_traffic (protocol_mode, hour_ts);");
            st.execute("CREATE INDEX IF NOT EXISTS idx_no_server_hour ON hourly_player_online (server_name, hour_ts);");
        }
    }

    private void migrateTrafficColumns(Statement st) throws SQLException {
        Set<String> columns = new HashSet<>();
        try (ResultSet rs = st.executeQuery("PRAGMA table_info(hourly_player_traffic);")) {
            while (rs.next()) {
                String name = rs.getString("name");
                if (name != null) {
                    columns.add(name.toLowerCase(Locale.ROOT));
                }
            }
        }
        if (!columns.contains("s2c_cache_hits")) {
            st.execute("ALTER TABLE hourly_player_traffic ADD COLUMN s2c_cache_hits INTEGER NOT NULL DEFAULT 0;");
            logger.info("[pwt-netopt] 已为旧版 SQLite 表 hourly_player_traffic 平滑迁移列 s2c_cache_hits。");
        }
        if (!columns.contains("s2c_cache_hit_bytes")) {
            st.execute("ALTER TABLE hourly_player_traffic ADD COLUMN s2c_cache_hit_bytes INTEGER NOT NULL DEFAULT 0;");
            logger.info("[pwt-netopt] 已为旧版 SQLite 表 hourly_player_traffic 平滑迁移列 s2c_cache_hit_bytes。");
        }
    }

    public synchronized void batchUpsert(List<TrafficRow> trafficRows, List<OnlineRow> onlineRows) throws SQLException {
        if (connection == null || connection.isClosed()) {
            return;
        }
        boolean oldAutoCommit = connection.getAutoCommit();
        connection.setAutoCommit(false);
        try {
            if (!trafficRows.isEmpty()) {
                String sql = """
                    INSERT INTO hourly_player_traffic
                        (hour_ts, server_name, player_uuid, protocol_mode, player_name,
                         s2c_raw, s2c_wire, s2c_packets, s2c_frames,
                         s2c_cache_hits, s2c_cache_hit_bytes,
                         c2s_raw, c2s_wire, c2s_packets)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(hour_ts, server_name, player_uuid, protocol_mode) DO UPDATE SET
                        player_name         = excluded.player_name,
                        s2c_raw             = s2c_raw + excluded.s2c_raw,
                        s2c_wire            = s2c_wire + excluded.s2c_wire,
                        s2c_packets         = s2c_packets + excluded.s2c_packets,
                        s2c_frames          = s2c_frames + excluded.s2c_frames,
                        s2c_cache_hits      = s2c_cache_hits + excluded.s2c_cache_hits,
                        s2c_cache_hit_bytes = s2c_cache_hit_bytes + excluded.s2c_cache_hit_bytes,
                        c2s_raw             = c2s_raw + excluded.c2s_raw,
                        c2s_wire            = c2s_wire + excluded.c2s_wire,
                        c2s_packets         = c2s_packets + excluded.c2s_packets
                """;
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    for (TrafficRow r : trafficRows) {
                        ps.setLong(1, r.hourTs());
                        ps.setString(2, r.serverName());
                        ps.setString(3, r.playerUuid());
                        ps.setString(4, r.protocolMode());
                        ps.setString(5, r.playerName());
                        ps.setLong(6, r.s2cRaw());
                        ps.setLong(7, r.s2cWire());
                        ps.setLong(8, r.s2cPackets());
                        ps.setLong(9, r.s2cFrames());
                        ps.setLong(10, r.s2cCacheHits());
                        ps.setLong(11, r.s2cCacheHitBytes());
                        ps.setLong(12, r.c2sRaw());
                        ps.setLong(13, r.c2sWire());
                        ps.setLong(14, r.c2sPackets());
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            }

            if (!onlineRows.isEmpty()) {
                String sql = """
                    INSERT INTO hourly_player_online
                        (hour_ts, server_name, player_uuid, player_name, active_sec)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(hour_ts, server_name, player_uuid) DO UPDATE SET
                        player_name = excluded.player_name,
                        active_sec  = active_sec + excluded.active_sec
                """;
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    for (OnlineRow r : onlineRows) {
                        ps.setLong(1, r.hourTs());
                        ps.setString(2, r.serverName());
                        ps.setString(3, r.playerUuid());
                        ps.setString(4, r.playerName());
                        ps.setLong(5, r.activeSec());
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            }

            connection.commit();
        } catch (SQLException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(oldAutoCommit);
        }
    }

    public synchronized void purgeOlderThanDays(int retentionDays) {
        long cutoff = Instant.now().getEpochSecond() - retentionDays * 86400L;
        try (Statement st = connection.createStatement()) {
            st.executeUpdate("DELETE FROM hourly_player_traffic WHERE hour_ts < " + cutoff);
            st.executeUpdate("DELETE FROM hourly_player_online WHERE hour_ts < " + cutoff);
        } catch (SQLException e) {
            logger.warn("[pwt-netopt] 清理历史流量数据失败", e);
        }
    }

    public synchronized List<ModeSummaryRow> queryModeComparison(String serverFilter, long sinceHourTs) throws SQLException {
        boolean hasServer = serverFilter != null && !serverFilter.equalsIgnoreCase("all");
        String sql = """
            SELECT t.protocol_mode AS label,
                   t.protocol_mode AS protocol_mode,
                   SUM(t.s2c_raw) AS s2c_raw,
                   SUM(t.s2c_wire) AS s2c_wire,
                   SUM(t.s2c_packets) AS s2c_packets,
                   SUM(t.s2c_frames) AS s2c_frames,
                   SUM(t.s2c_cache_hits) AS s2c_cache_hits,
                   SUM(t.s2c_cache_hit_bytes) AS s2c_cache_hit_bytes,
                   SUM(t.c2s_raw) AS c2s_raw,
                   SUM(t.c2s_wire) AS c2s_wire,
                   SUM(t.c2s_packets) AS c2s_packets,
                   COALESCE((SELECT SUM(o.active_sec) FROM hourly_player_online o
                             WHERE o.hour_ts >= ?
        """ + (hasServer ? " AND o.server_name = ? " : "") + """
                             AND EXISTS (
                                 SELECT 1 FROM hourly_player_traffic t2
                                 WHERE t2.hour_ts = o.hour_ts
                                   AND t2.server_name = o.server_name
                                   AND t2.player_uuid = o.player_uuid
                                   AND t2.protocol_mode = t.protocol_mode
                             )), 0) AS active_sec
            FROM hourly_player_traffic t
            WHERE t.hour_ts >= ?
        """ + (hasServer ? " AND t.server_name = ? " : "") + """
            GROUP BY t.protocol_mode
            ORDER BY t.protocol_mode ASC
        """;
        List<ModeSummaryRow> out = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            int i = 1;
            ps.setLong(i++, sinceHourTs);
            if (hasServer) ps.setString(i++, serverFilter);
            ps.setLong(i++, sinceHourTs);
            if (hasServer) ps.setString(i, serverFilter);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readModeSummaryRow(rs));
                }
            }
        }
        return out;
    }

    public synchronized List<ModeSummaryRow> queryTopPlayers(String serverFilter, long sinceHourTs, int limit) throws SQLException {
        boolean hasServer = serverFilter != null && !serverFilter.equalsIgnoreCase("all");
        String sql = """
            SELECT t.player_name AS label,
                   t.protocol_mode AS protocol_mode,
                   SUM(t.s2c_raw) AS s2c_raw,
                   SUM(t.s2c_wire) AS s2c_wire,
                   SUM(t.s2c_packets) AS s2c_packets,
                   SUM(t.s2c_frames) AS s2c_frames,
                   SUM(t.s2c_cache_hits) AS s2c_cache_hits,
                   SUM(t.s2c_cache_hit_bytes) AS s2c_cache_hit_bytes,
                   SUM(t.c2s_raw) AS c2s_raw,
                   SUM(t.c2s_wire) AS c2s_wire,
                   SUM(t.c2s_packets) AS c2s_packets,
                   COALESCE((SELECT SUM(o.active_sec) FROM hourly_player_online o
                             WHERE o.player_uuid = t.player_uuid AND o.hour_ts >= ?
        """ + (hasServer ? " AND o.server_name = ? " : "") + """
                   ), 0) AS active_sec
            FROM hourly_player_traffic t
            WHERE t.hour_ts >= ?
        """ + (hasServer ? " AND t.server_name = ? " : "") + """
            GROUP BY t.player_uuid, t.protocol_mode
            ORDER BY s2c_wire DESC
            LIMIT ?
        """;
        List<ModeSummaryRow> out = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            int i = 1;
            ps.setLong(i++, sinceHourTs);
            if (hasServer) ps.setString(i++, serverFilter);
            ps.setLong(i++, sinceHourTs);
            if (hasServer) ps.setString(i++, serverFilter);
            ps.setInt(i, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readModeSummaryRow(rs));
                }
            }
        }
        return out;
    }

    public synchronized List<ModeSummaryRow> queryPlayerStats(String playerName, long sinceHourTs) throws SQLException {
        String sql = """
            SELECT t.server_name AS label,
                   t.protocol_mode AS protocol_mode,
                   SUM(t.s2c_raw) AS s2c_raw,
                   SUM(t.s2c_wire) AS s2c_wire,
                   SUM(t.s2c_packets) AS s2c_packets,
                   SUM(t.s2c_frames) AS s2c_frames,
                   SUM(t.s2c_cache_hits) AS s2c_cache_hits,
                   SUM(t.s2c_cache_hit_bytes) AS s2c_cache_hit_bytes,
                   SUM(t.c2s_raw) AS c2s_raw,
                   SUM(t.c2s_wire) AS c2s_wire,
                   SUM(t.c2s_packets) AS c2s_packets,
                   COALESCE((SELECT SUM(o.active_sec) FROM hourly_player_online o
                             WHERE LOWER(o.player_name) = LOWER(?) AND o.server_name = t.server_name AND o.hour_ts >= ?), 0) AS active_sec
            FROM hourly_player_traffic t
            WHERE t.hour_ts >= ? AND LOWER(t.player_name) = LOWER(?)
            GROUP BY t.server_name, t.protocol_mode
            ORDER BY s2c_wire DESC
        """;
        List<ModeSummaryRow> out = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, playerName);
            ps.setLong(2, sinceHourTs);
            ps.setLong(3, sinceHourTs);
            ps.setString(4, playerName);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readModeSummaryRow(rs));
                }
            }
        }
        return out;
    }

    public synchronized Path exportCsv(Path exportDir, long sinceHourTs) throws SQLException, IOException {
        Files.createDirectories(exportDir);
        Path outPath = exportDir.resolve("netopt-traffic-export-" + Instant.now().getEpochSecond() + ".csv");
        String sql = """
            SELECT hour_ts, server_name, player_uuid, protocol_mode, player_name,
                   s2c_raw, s2c_wire, s2c_packets, s2c_frames,
                   s2c_cache_hits, s2c_cache_hit_bytes,
                   c2s_raw, c2s_wire, c2s_packets
            FROM hourly_player_traffic
            WHERE hour_ts >= ?
            ORDER BY hour_ts DESC, server_name ASC, s2c_wire DESC
        """;
        try (PreparedStatement ps = connection.prepareStatement(sql);
             BufferedWriter bw = Files.newBufferedWriter(outPath, StandardCharsets.UTF_8)) {
            bw.write("hour,server,player_uuid,protocol_mode,player_name,s2c_raw_bytes,s2c_wire_bytes,s2c_packets,s2c_frames,avg_pkts_per_frame,s2c_save_pct,s2c_cache_hits,s2c_cache_hit_bytes,s2c_cache_hit_rate_pct,c2s_raw_bytes,c2s_wire_bytes,c2s_packets\n");
            ps.setLong(1, sinceHourTs);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long s2cRaw = rs.getLong("s2c_raw");
                    long s2cWire = rs.getLong("s2c_wire");
                    long s2cPkts = rs.getLong("s2c_packets");
                    long s2cFrames = rs.getLong("s2c_frames");
                    long s2cCacheHits = rs.getLong("s2c_cache_hits");
                    long s2cCacheHitBytes = rs.getLong("s2c_cache_hit_bytes");
                    double avgPktsPerFrame = s2cFrames > 0 ? (double) s2cPkts / s2cFrames : 0.0;
                    double savePct = s2cRaw > 0 ? (1.0 - (double) s2cWire / s2cRaw) * 100.0 : 0.0;
                    double cacheHitRatePct = s2cRaw > 0 ? (double) s2cCacheHitBytes * 100.0 / s2cRaw : 0.0;
                    bw.write(String.format(Locale.ROOT,
                            "%s,%s,%s,%s,%s,%d,%d,%d,%d,%.2f,%.2f%%,%d,%d,%.2f%%,%d,%d,%d\n",
                            HOUR_FMT.format(Instant.ofEpochSecond(rs.getLong("hour_ts"))),
                            rs.getString("server_name"),
                            rs.getString("player_uuid"),
                            rs.getString("protocol_mode"),
                            rs.getString("player_name"),
                            s2cRaw, s2cWire, s2cPkts, s2cFrames,
                            avgPktsPerFrame, savePct,
                            s2cCacheHits, s2cCacheHitBytes, cacheHitRatePct,
                            rs.getLong("c2s_raw"), rs.getLong("c2s_wire"), rs.getLong("c2s_packets")));
                }
            }
        }
        return outPath;
    }

    private static ModeSummaryRow readModeSummaryRow(ResultSet rs) throws SQLException {
        return new ModeSummaryRow(
                rs.getString("label"),
                rs.getString("protocol_mode"),
                rs.getLong("s2c_raw"),
                rs.getLong("s2c_wire"),
                rs.getLong("s2c_packets"),
                rs.getLong("s2c_frames"),
                rs.getLong("s2c_cache_hits"),
                rs.getLong("s2c_cache_hit_bytes"),
                rs.getLong("c2s_raw"),
                rs.getLong("c2s_wire"),
                rs.getLong("c2s_packets"),
                rs.getLong("active_sec")
        );
    }

    @Override
    public synchronized void close() {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
            }
        }
    }

    public record TrafficRow(
            long hourTs, String serverName, String playerUuid, String protocolMode, String playerName,
            long s2cRaw, long s2cWire, long s2cPackets, long s2cFrames,
            long s2cCacheHits, long s2cCacheHitBytes,
            long c2sRaw, long c2sWire, long c2sPackets
    ) {
        public TrafficRow(
                long hourTs, String serverName, String playerUuid, String protocolMode, String playerName,
                long s2cRaw, long s2cWire, long s2cPackets, long s2cFrames,
                long c2sRaw, long c2sWire, long c2sPackets
        ) {
            this(hourTs, serverName, playerUuid, protocolMode, playerName,
                    s2cRaw, s2cWire, s2cPackets, s2cFrames, 0L, 0L, c2sRaw, c2sWire, c2sPackets);
        }
    }

    public record OnlineRow(
            long hourTs, String serverName, String playerUuid, String playerName, long activeSec
    ) {}

    public record ModeSummaryRow(
            String label, String protocolMode,
            long s2cRaw, long s2cWire, long s2cPackets, long s2cFrames,
            long s2cCacheHits, long s2cCacheHitBytes,
            long c2sRaw, long c2sWire, long c2sPackets, long activeSec
    ) {
        public ModeSummaryRow(
                String label, String protocolMode,
                long s2cRaw, long s2cWire, long s2cPackets, long s2cFrames,
                long c2sRaw, long c2sWire, long c2sPackets, long activeSec
        ) {
            this(label, protocolMode, s2cRaw, s2cWire, s2cPackets, s2cFrames, 0L, 0L,
                    c2sRaw, c2sWire, c2sPackets, activeSec);
        }

        public double avgPktsPerFrame() {
            return s2cFrames > 0 ? (double) s2cPackets / s2cFrames : 0.0;
        }

        public double s2cSavePct() {
            return s2cRaw > 0 ? (1.0 - (double) s2cWire / s2cRaw) * 100.0 : 0.0;
        }

        /**
         * S2C 会话缓存字节命中率（{@code s2c_cache_hit_bytes / s2c_raw * 100%}）。
         */
        public double s2cCacheHitRatePct() {
            return s2cRaw > 0 ? (double) s2cCacheHitBytes * 100.0 / s2cRaw : 0.0;
        }
    }
}
