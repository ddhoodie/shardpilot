"""Plots from loadgen CSV files.

Usage: python plot_latency.py results/run-a.csv results/run-b.csv -o results/figures

Figures:
  - p99 latency per 1 s window over time, one line per run
  - latency CDF per run
  - share of requests above the SLO threshold (50 ms)
"""

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

SLO_US = 50_000


def load(paths):
    frames = []
    for path in paths:
        df = pd.read_csv(path)
        df["run"] = Path(path).stem
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def p99_over_time(df):
    work = df.copy()
    work["sec"] = (work["sent_at_us"] // 1_000_000).astype(int)
    rows = []
    for (run, sec), group in work.groupby(["run", "sec"], sort=True):
        rows.append({"run": run, "sec": int(sec), "p99_ms": group["latency_us"].quantile(0.99) / 1000})
    return pd.DataFrame(rows)


def slo_share(df, slo_us=SLO_US):
    rows = []
    for run, group in df.groupby("run", sort=True):
        rows.append({"run": run, "share": float((group["latency_us"] > slo_us).mean())})
    return pd.DataFrame(rows)


def write_figures(df, out_dir):
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    series = p99_over_time(df)
    fig, ax = plt.subplots()
    for run, group in series.groupby("run", sort=True):
        ax.plot(group["sec"], group["p99_ms"], label=run)
    ax.set_xlabel("vreme (s)")
    ax.set_ylabel("p99 (ms)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(out / "p99.png")
    plt.close(fig)

    fig, ax = plt.subplots()
    for run, group in df.groupby("run", sort=True):
        lat = group["latency_us"].sort_values().to_numpy() / 1000
        if len(lat) == 0:
            continue
        ys = [i / (len(lat) - 1) if len(lat) > 1 else 1 for i in range(len(lat))]
        ax.plot(lat, ys, label=run)
    ax.set_xlabel("latencija (ms)")
    ax.set_ylabel("udeo zahteva")
    ax.legend()
    fig.tight_layout()
    fig.savefig(out / "cdf.png")
    plt.close(fig)

    share = slo_share(df)
    fig, ax = plt.subplots()
    ax.bar(share["run"], share["share"])
    ax.set_ylabel("udeo sporiji od 50 ms")
    ax.set_ylim(0, 1)
    fig.tight_layout()
    fig.savefig(out / "slo.png")
    plt.close(fig)
    return share


def main(argv):
    parser = argparse.ArgumentParser(description="Plot latency CSVs from the load generator")
    parser.add_argument("paths", nargs="+", help="loadgen CSV files, one per run")
    parser.add_argument("-o", "--out", default="results/figures", help="directory for png files")
    args = parser.parse_args(argv)
    share = write_figures(load(args.paths), args.out)
    for row in share.itertuples(index=False):
        print(f"{row.run}: {row.share:.1%} over 50 ms")


if __name__ == "__main__":
    import sys

    main(sys.argv[1:])
