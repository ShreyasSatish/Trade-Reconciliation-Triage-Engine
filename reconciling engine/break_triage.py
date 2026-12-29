class BreakTriage:
    def __init__(self) -> None:
        self.handlers = {
            "ORPHAN_ORDER": self.handle_orphan,
            "PHAMTON_FILL": self.handle_phantom,
            "SYMBOL_MISMATCH": self.handle_symbol_mismatch,
            "QTY_MISMATCH": self.handle_qty_mismatch,
            "PRICE_MISMATCH": self.handle_price_mismatch,
        }

    def handle_orphan(self, break_row: tuple) -> None:
        pass

    def handle_phantom(self, break_row: tuple) -> None:
        pass

    def handle_symbol_mismatch(self, break_row: tuple) -> None:
        pass

    def handle_qty_mismatch(self, break_row: tuple) -> None:
        pass

    def handle_price_mismatch(self, break_row: tuple) -> None:
        pass

    def triage_all(self, trade_breaks: list[tuple]) -> None:
        pass
