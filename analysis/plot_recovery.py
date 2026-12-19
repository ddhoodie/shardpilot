"""Compare static-policy recovery runs from scripts/run_recovery.sh.

Usage: python analysis/plot_recovery.py results/recovery-*/summary.json -o results/recovery-comparison.png
"""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def load(paths):
    rows = []
    workload = None
    for path in paths:
        with open(path, encoding="utf-8") as file:
            row = json.load(file)
        settings = (row["write_rate"], row["replication_delay"])
        if workload is None:
            workload = settings
        elif settings != workload:
            raise ValueError(f"{path}: write rate and backup delay must match across runs")
        if row["unverified"]:
            raise ValueError(f"{path}: {row['unverified']} writes could not be verified")
        if row["acknowledged_before_crash"] == 0:
            raise ValueError(f"{path}: no acknowledged writes before crash")
        row["run"] = Path(path).parent.name
        rows.append(row)
    return rows


def plot(rows, output):
    fig, (latency, loss) = plt.subplots(1, 2, figsize=(11, 4))
    labels = [f"{row['mode']} / {row['heartbeat_timeout']}" for row in rows]
    x = list(range(len(rows)))
    width = 0.26
    for offset, field, label in [
        (-width, "detection_ms", "detection"),
        (0, "read_recovery_ms", "first successful read"),
        (width, "replica_restore_ms", "replacement backup"),
    ]:
        latency.bar([i + offset for i in x], [r[field] for r in rows], width, label=label)
    latency.set_ylabel("time since crash (ms)")
    latency.set_xticks(x, labels, rotation=25, ha="right")
    latency.legend()

    shares = [100 * r["lost"] / r["acknowledged_before_crash"] for r in rows]
    loss.bar(x, shares)
    loss.set_ylabel("acknowledged writes lost (%)")
    loss.set_xticks(x, labels, rotation=25, ha="right")
    loss.set_ylim(bottom=0)
    fig.tight_layout()
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output)
    plt.close(fig)
    for row, share in zip(rows, shares):
        print(
            f"{row['run']}: detection={row['detection_ms']:.1f}ms, "
            f"read={row['read_recovery_ms']:.1f}ms, "
            f"backup={row['replica_restore_ms']:.1f}ms, "
            f"lost={row['lost']}/{row['acknowledged_before_crash']} ({share:.1f}%)"
        )


def main():
    parser = argparse.ArgumentParser(description="Compare recovery experiment summaries")
    parser.add_argument("paths", nargs="+", help="summary.json files")
    parser.add_argument("-o", "--output", default="results/recovery-comparison.png")
    args = parser.parse_args()
    plot(load(args.paths), args.output)


if __name__ == "__main__":
    main()
