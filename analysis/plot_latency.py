"""Plots from loadgen CSV files.

Usage: python plot_latency.py results/run-static.csv results/run-reactive.csv ...

Planned figures:
  - p99 latency per 1 s window over time, one line per run (#4)
  - latency CDF per run (#4)
  - share of requests above the SLO threshold (#4)
  - vertical markers for migrations and node failures (#17, #24)
"""

import sys

import matplotlib.pyplot as plt
import pandas as pd


def load(path):
    return pd.read_csv(path)


def main(paths):
    # TODO(#4)
    raise NotImplementedError


if __name__ == "__main__":
    main(sys.argv[1:])
