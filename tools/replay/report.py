"""Validate a replay result against the frozen traces and produce a local comparison report."""
import argparse
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "run/replay/v1"


def read_rows(path, delimiter=","):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f, delimiter=delimiter))


def fit_summary(data):
    sums = {}
    for row in read_rows(data / "fit.tsv", "\t"):
        pair = (row["scenario"], row["direction"])
        target = sums.setdefault(pair, {})
        for col in ("target_packets", "packets", "target_payload", "payload", "target_wire", "zlib_wire"):
            target[col] = target.get(col, 0) + float(row[col])
    return sums


def compare(data, current, baseline):
    fit = fit_summary(data)
    reference = {(r["trace"], r["direction"], r["preset"]): r for r in read_rows(baseline)}
    inputs = read_rows(current)
    same_run = {(r["trace"], r["direction"]): r for r in inputs if r["preset"] == "default"}
    verified = {}
    records = []
    for row in inputs:
        name, direction, preset = row["trace"], row["direction"], row["preset"]
        targets = fit[name, direction]
        if name not in verified:
            verified[name] = hashlib.sha256((data / f"{name}.pwr.gz").read_bytes()).hexdigest()
        matched = reference.get((name, direction, preset))
        previous = matched or reference.get((name, direction, "default"))
        if previous is None:
            raise ValueError(f"Missing baseline: {name}/{direction}/{preset}")
        base = matched or same_run.get((name, direction)) or previous
        if row["sha256"] != verified[name] or previous["sha256"] != row["sha256"] or base["sha256"] != row["sha256"]:
            raise ValueError(f"Trace checksum differs: {name}. Use the matching corpus and baseline.")
        if any(row[col] != base[col] for col in ("packets", "raw_bytes", "zlib_bytes")):
            raise ValueError(f"Incompatible reference or baseline: {name}/{direction}")
        if int(row["packets"]) != targets["packets"] or int(row["zlib_bytes"]) != targets["zlib_wire"]:
            raise ValueError(f"Fit report differs: {name}/{direction}")
        changes = {}
        for col in ("wire_bytes", "encode_ms", "decode_ms"):
            before = float(base[col])
            changes["delta_" + col + "_pct"] = round(100 * (float(row[col]) / before - 1), 3) if before else None
        records.append(dict(row, reference=base["preset"], reference_run="prior" if base is previous else "current", **changes))
    if not records:
        raise ValueError("Empty result")
    return records, fit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("current", type=Path, nargs="?")
    parser.add_argument("--data", type=Path, default=DATA)
    parser.add_argument("--base", type=Path, help="Compare against matching presets from this CSV")
    args = parser.parse_args()
    current = args.current or args.data / "baseline.csv"
    base = args.base or args.data / "baseline.csv"
    rows, fit = compare(args.data, current, base)
    destination = current.with_suffix(".html")
    fit_rows = [{"trace": name, "direction": d, **metrics} for (name, d), metrics in fit.items()
                if any(r["trace"] == name and r["direction"] == d for r in rows)]
    payload = dict(rows=rows, fit=fit_rows, baseline=base.name, current=current.name,
                   same_file=current.resolve() == base.resolve())
    template = Path(__file__).with_name("report.html").read_text(encoding="utf-8")
    encoded = json.dumps(payload, ensure_ascii=False).replace("<", "\\u003c")
    destination.write_text(template.replace("__REPLAY_DATA__", encoded), encoding="utf-8")
    if current.resolve() != base.resolve():
        with current.with_suffix(".delta.csv").open("w", encoding="utf-8", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        for r in rows:
            print(r["trace"], r["direction"], r["preset"], "vs", r["reference_run"], r["reference"],
                  "wire", r["delta_wire_bytes_pct"],
                  "% encode", r["delta_encode_ms_pct"], "% decode", r["delta_decode_ms_pct"], "%")
    print(destination)


if __name__ == "__main__":
    main()
