from dataclasses import dataclass, field

@dataclass
class ReconciliationReport:
    duplicates: list[tuple] = field(default_factory=list)
    trade_breaks: list[tuple] = field(default_factory=list)
    seq_gaps: list[tuple] = field(default_factory=list)


    def summary(self) -> None:
        print(f"Duplicates found: {len(self.duplicates)}")
        for dup in self.duplicates:
            print(f"    [DUPLICATE] {dup}")

        print(f"\nSequence gaps found: {len(self.seq_gaps)}")
        for missing_from, missing_to, gap_size, status in self.seq_gaps:
            print(f"   [SEQ_GAP] missing {missing_from}..{missing_to} (count={gap_size} | {status})")

        print(f"\nTrade breaks found: {len(self.trade_breaks)}")
        for brk in self.trade_breaks:
            print(f"    [BREAK] {brk}")