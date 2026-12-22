import csv
import statistics
from pathlib import Path

for sc in ("baseline", "loss5", "asym_delay", "churn"):
    dirs = sorted(Path("results").glob(f"{sc}_*"), key=lambda p: p.stat().st_mtime)[-5:]
    times, pcts, dup_pcts, fast_shares = [], [], [], []
    for d in dirs:
        served = {}
        for f in sorted(d.glob("client_*_metrics.csv")):
            row = next(csv.DictReader(f.open()))
            cid = int(row["client_id"])
            if sc == "churn" and cid == 2:
                continue
            times.append(float(row["completion_time_ms"]))
            pcts.append(float(row["completion_pct"]))
            dups = int(row["duplicate_chunk_count"])
            dup_pcts.append(dups / (256 + dups) * 100.0)
            served[cid] = int(row["chunks_served"])
        tot_s = sum(served.values())
        if tot_s > 0:
            fast_shares.append((served.get(3, 0) + served.get(4, 0)) / tot_s * 100.0)
    print(
        f"[{sc:10s}] runs={len(dirs)} | min_pct={min(pcts):.1f}% | "
        f"time(min/med/max)={min(times):.0f}/{statistics.median(times):.0f}/{max(times):.0f} ms | "
        f"med_dup={statistics.median(dup_pcts):.2f}% | med_C3+C4={statistics.median(fast_shares):.1f}%"
    )
