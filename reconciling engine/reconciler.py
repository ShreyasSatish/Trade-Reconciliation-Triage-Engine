from dataclasses import dataclass
import duckdb

DB_PATH = "trades/trades.duckdb"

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


class Reconciler:
    def __init__(self, db_path: str = DB_PATH) -> None:
        self.db_path = db_path


    def _find_duplicates(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Find any exec_id that appears more than once on an exchange feed"""

        query = """
            SELECT exec_id, COUNT(*) as occurences
            FROM exchange_drop_copy
            GROUP BY exec_id
            HAVING COUNT(*) > 1
        """

        return con.execute(query).fetchall()


    def _find_trade_breaks(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Compare internal_trades and exchange_drop_copy on exec_id"""

        query = """
            SELECT 
                COALESCE(i.exec_id, e.exec_id) AS exec_id,
                CASE
                    WHEN i.exec_id is NULL THEN 'PHANTOM_FILL'
                    WHEN e.exec_id is NULL THEN 'ORPHAN_ORDER'
                    WHEN i.symbol != e.symbol THEN 'SYMBOL_MISMATCH'
                    WHEN i.quantity != e.quantity THEN 'QTY_MISMATCH'
                    WHEN i.price != e.price THEN 'PRICE_MISMATCH'
                END AS break_type,
                i.symbol AS internal_symbol,
                e.symbol AS exchange_symbol,
                i.quantity AS internal_quantity,
                e.quantity AS exchange_quantity,
                i.price AS internal_price,
                e.price AS exchange_price
            FROM internal_trades i
            FULL OUTER JOIN exchange_drop_copy e
                ON i.exec_id = e.exec_id
            WHERE
                i.exec_id IS NULL
                OR e.exec_id is NULL
                OR i.symbol != e.symbol
                OR i.quantity != e.quantity
                OR i.price != e.price
            ORDER BY break_type, exec_id
        """

        return con.execute(query).fetchall()


    def _find_orphan_order(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """"""


    def run(self) -> ReconciliationReport:
        with duckdb.connect(DB_PATH, read_only=True) as con:
            return ReconciliationReport(
                duplicates=self._find_duplicates(con),
                trade_breaks=self._find_trade_breaks(con),
            )


def main() -> None:
    report = Reconciler().run()
    report.summary()


if __name__ == "__main__":
    main()