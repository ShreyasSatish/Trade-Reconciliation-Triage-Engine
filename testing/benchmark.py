import argparse
import time
import sys
from pathlib import Path
from collections import Counter

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "simulator"))
sys.path.insert(0, str(ROOT / "reconciling engine"))

from reconciling_engine.reconciler import Reconciler
from simulator import init_db, generate_batch
from constants import DB_PATH


def timed(label: str, fn):
    start = time.perf_counter()
    result = fn()
    elapsed_ms = (time.perf_counter() - start) * 1000
    print(f"    {label:<22} {elapsed_ms:>8.2f} ms    ({len(result):,} rows)")
    return result, elapsed_ms

def run_benchmark(num_trades: int, db_path: str = DB_PATH) -> None:
    print(f"\n=== Benchmark: {num_trades:,} simulated trades ===")

    with duckdb.connect(db_path) as con:
        init_db(con)
        t0 = time.perf_counter()
        generate_batch(con, num_trades, log_faults=False, fast_mode=True)
        gen_ms = (time.perf_counter() - t0) * 1000
        print(f"    {'Data generation':<22} {gen_ms:>8.2f} ms")

    reconciler = Reconciler(db_path=db_path)
    print("\n=== Reconciliation Latency ===")
    with duckdb.connect(db_path, read_only=True) as con:
        total_start = time.perf_counter()
        duplicates, _ = timed("duplicates", lambda: reconciler._find_duplicates(con))
        seq_gaps, _ = timed("seq_gaps", lambda: reconciler._find_seq_gaps(con))
        trade_breaks, _ = timed("trade_breaks", lambda: reconciler._find_trade_breaks(con))
        position_breaks, _ = timed("position_breaks", lambda: reconciler._find_position_breaks(con))
        total_ms = (time.perf_counter() - total_start) * 1000

    print(f"  {'TOTAL RECON':<22} {total_ms:>8.2f} ms")

    # Break counts per category (row[1] is break_type)
    counts = Counter(row[1] for row in trade_breaks)
    print("\n--- Break Counts by Category ---")
    for break_type, count in sorted(counts.items()):
        print(f"  {break_type:<20} {count:>8,}")
    print(f"  {'DUPLICATE':<20} {len(duplicates):>8,}")
    print(f"  {'SEQ_GAP':<20} {len(seq_gaps):>8,}")
    print(f"  {'POSITION_BREAK':<20} {len(position_breaks):>8,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-trades", type=int, default=100_000)
    args = parser.parse_args()
    run_benchmark(args.num_trades)