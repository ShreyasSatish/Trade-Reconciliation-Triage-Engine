import argparse
import time
import sys
from pathlib import Path

import statistics
import pyarrow.compute as pc

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "simulator"))
sys.path.insert(0, str(ROOT / "reconciling engine"))

from reconciling_engine.reconciler import Reconciler
from simulator import init_db, generate_batch
from constants import DB_PATH


def timed_median(label: str, fn, runs: int = 10):
    fn() # warm-up, untimed
    times = []
    result = None
    for _ in range(runs):
        start = time.perf_counter()
        result = fn()
        times.append((time.perf_counter() - start) * 1000)

    median_ms = statistics.median(times)
    print(
        f"  {label:<22} {median_ms:>8.2f} ms    "
        f"(min={min(times):.2f}, max={max(times):.2f})  ({len(result):,} rows)"
    )
    return result, median_ms

def run_benchmark(num_trades: int, db_path: str = DB_PATH) -> None:
    print(f"\n=== Benchmark: {num_trades:,} simulated trades ===")

    with duckdb.connect(db_path) as con:
        init_db(con)
        t0 = time.perf_counter()
        generate_batch(con, num_trades, log_faults=False, fast_mode=True)
        gen_ms = (time.perf_counter() - t0) * 1000
        print(f"    {'Data generation':<22} {gen_ms:>8.2f} ms")

    reconciler = Reconciler(db_path=db_path)
    print(f"\n=== Reconciliation Latency (median of 10 runs, 1 warm-up) ===")
    with duckdb.connect(db_path, read_only=True) as con:
        duplicates, dup_ms = timed_median("duplicates", lambda: reconciler._find_duplicates(con))
        seq_gaps, seq_ms = timed_median("seq_gaps", lambda: reconciler._find_seq_gaps(con))
        trade_breaks, trade_ms = timed_median("trade_breaks", lambda: reconciler._find_trade_breaks(con))
        position_breaks, pos_ms = timed_median("position_breaks", lambda: reconciler._find_position_breaks(con))

    total_ms = dup_ms + seq_ms + trade_ms + pos_ms
    print(f"  {'TOTAL RECON':<22} {total_ms:>8.2f} ms")
    print(f"  {'THROUGHPUT':<22} {num_trades / (total_ms / 1000):>8,.0f} trades/s")

    print("\n--- Break Counts by Category ---")
    # Break counts per category (row[1] is break_type)
    if trade_breaks.num_rows > 0:
        counts_tbl = pc.value_counts(trade_breaks["break_type"])
        for item in sorted(counts_tbl.to_pylist(), key=lambda x: x["values"]):
            print(f"    {item['values']:<20} {item['counts']:>8,}")

    print(f"  {'DUPLICATE':<20} {duplicates.num_rows:>8,}")
    print(f"  {'SEQ_GAP':<20} {seq_gaps.num_rows:>8,}")
    print(f"  {'POSITION_BREAK':<20} {position_breaks.num_rows:>8,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-trades", type=int, default=100_000)
    args = parser.parse_args()
    run_benchmark(args.num_trades)