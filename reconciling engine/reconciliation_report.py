from dataclasses import dataclass

@dataclass
class ReconciliationReport:
    duplicates: list[tuple]
    trade_breaks: list[tuple]

    def summary(self) -> None:
        print(f"Duplicates found: {len(self.duplicates)}")
        for row in self.duplicates:
            print("    [DUPLICATE]", row)

        print(f"\nTrade breaks found: {len(self.trade_breaks)}")
        for row in self.trade_breaks:
            print("    [BREAK]", row)