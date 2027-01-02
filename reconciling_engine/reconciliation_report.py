from dataclasses import dataclass, field
import pyarrow as pa
import pyarrow.compute as pc


def _empty_table() -> pa.Table:
    return pa.Table({})


@dataclass
class ReconciliationReport:
    duplicates: list[tuple] = field(default_factory=_empty_table)
    trade_breaks: list[tuple] = field(default_factory=_empty_table)
    seq_gaps: list[tuple] = field(default_factory=_empty_table)
    position_breaks: list[tuple] = field(default_factory=_empty_table)


    def summary(self, max_rows: int = 20) -> None:
        print(f"Sequence gaps found: {self.seq_gaps.num_rows:,}")
        for row in self.seq_gaps.slice(0, max_rows).to_pylist():
            print(
                f"  [SEQ_GAP] missing {row['missing_from']}..{row['missing_to']} "
                f"(count={row['gap_size']}) | {row['status']}"
            )

        print(f"\nDuplicates found: {self.duplicates.num_rows:,}")
        for row in self.duplicates.slice(0, max_rows).to_pylist():
            print(f"    [DUPLICATE] {row['exec_id']} (x{row['occurrences']}) | {row['status']}")

        print(f"\nTrade breaks found: {self.trade_breaks.num_rows:,}")
        if self.trade_breaks.num_rows > 0:
            counts = pc.value_counts(self.trade_breaks["break_type"]).to_pylist()
            for item in counts:
                print(f"    {item['values']:<18} {item['counts']:,}")

            print("  Sample:")
            for row in self.trade_breaks.slice(0, max_rows).to_pylist():
                print(
                    f"    [BREAK] {row['exec_id']} | {row['break_type']} | {row['status']}"
                )

        print(f"\nPosition breaks found: {self.position_breaks.num_rows:,}")
        for row in self.position_breaks.to_pylist():
            print(
                f"    [POS_BREAK] {row['symbol']} "
                f"| qty: int={row['internal_qty']}, exg={row['exchange_qty']} (diff={row['qty_diff']:+d}) "
                f"| notional: diff=${row['notional_diff']:+,.2f}"
            )