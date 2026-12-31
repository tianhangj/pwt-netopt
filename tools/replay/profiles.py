"""Create anonymised rate and byte targets. Only Python's standard library is used."""
import argparse
import csv
import json
import sqlite3
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STORE = ROOT / "run/replay/v1"
PACKETS = "hourly_player_packet_traffic"
ONLINE = "hourly_player_online"
KEY = "hour_ts,server_name,player_uuid"
COUNTERS = "s2c_packets s2c_raw s2c_wire c2s_packets c2s_raw c2s_wire".split()
SUMS = ",".join(f"SUM({col})" for col in COUNTERS)


def extract(db, out):
    out.mkdir(parents=True, exist_ok=True)
    if (out / "manifest.sha256").exists():
        raise FileExistsError(f"Choose a new --out directory for a fresh dataset: {out}")
    summary = dict(zip(COUNTERS, db.execute(f"SELECT {SUMS} FROM {PACKETS}").fetchone()))
    hours, players, seconds = db.execute(f"""
        SELECT count(DISTINCT hour_ts),count(DISTINCT player_uuid),sum(active_sec) FROM {ONLINE}
    """).fetchone()
    summary.update(hours=hours, players=players, active_seconds=seconds)
    # Only use long enough rows to avoid a few seconds of connection setup dominating a peak.
    windows = db.execute(f"""
        SELECT {KEY},active_sec,1.0*sum(s2c_packets)/active_sec,
               1.0*sum(CASE WHEN packet_type='PLAY:CHUNK_DATA' THEN s2c_packets ELSE 0 END)/active_sec,
               1.0*sum(CASE WHEN packet_type GLOB 'CUSTOM:pwt_litematica_printer:*' THEN c2s_packets ELSE 0 END)/active_sec
        FROM {PACKETS} JOIN {ONLINE} USING ({KEY})
        WHERE active_sec >= 300 GROUP BY {KEY} HAVING sum(s2c_packets)>0 ORDER BY {KEY}
    """).fetchall()
    if not windows:
        raise ValueError("No active player-hours of at least 300 seconds")
    busy = max(windows, key=lambda w: w[4])
    exploration = max(windows, key=lambda w: w[5])
    printing = max(windows, key=lambda w: w[6])
    quiet = min(windows, key=lambda w: w[4])
    scenarios = [
        ("mean", 120, None), ("peak", 8, busy), ("explore", 8, exploration),
        ("printer", 20, printing), ("quiet", 60, quiet),
    ]
    summary["scenarios"] = {}
    with (out / "profiles.tsv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerow(["scenario", "duration_s", "source_s", "type", *COUNTERS])
        for name, duration, row in scenarios:
            where, params, active = ("", (), seconds) if row is None else (
                f"WHERE ({KEY})=(?,?,?)", row[:3], row[3])
            totals = dict(zip(COUNTERS, db.execute(f"SELECT {SUMS} FROM {PACKETS} {where}", params).fetchone()))
            totals.update(server=row[1] if row else "all", source_s=active, duration_s=duration)
            summary["scenarios"][name] = totals
            for kind, *values in db.execute(f"""
                SELECT packet_type,{SUMS} FROM {PACKETS} {where}
                GROUP BY packet_type ORDER BY packet_type
            """, params):
                if kind.startswith(("PLAY:", "CUSTOM:")):
                    writer.writerow([name, duration, active, kind, *values])
            print(f"{name:9} {totals['server']:10} {totals['s2c_packets']/active:8.1f} S2C/s, "
                  f"{totals['c2s_packets']/active:6.1f} C2S/s (before filtering)")
    (out / "source.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=ROOT.parent / "velocity-traffic-stats/data/traffic-stats.db")
    parser.add_argument("--out", type=Path, default=STORE)
    args = parser.parse_args()
    with closing(sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        conn.execute("BEGIN")
        extract(conn, args.out)
