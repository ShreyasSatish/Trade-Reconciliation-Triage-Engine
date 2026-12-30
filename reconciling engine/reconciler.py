from dataclasses import dataclass
from break_triage import BreakTriage
from reconciliation_report import ReconciliationReport
import duckdb

DB_PATH = "trades/trades.duckdb"
SYMBOLS = {
    "AAPL": 225.0,
    "MSFT": 420.0,
    "NVDA": 125.0,
    "TSLA": 250.0,
    "AMZN": 200.0,
}


class Reconciler:
    def __init__(self, db_path: str = DB_PATH) -> None:
        self.db_path = db_path


    def _find_duplicates(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Find any exec_id that appears more than once on an exchange feed"""

        query = """
            SELECT exec_id, COUNT(*) as occurrences
            FROM exchange_drop_copy
            GROUP BY exec_id
            HAVING COUNT(*) > 1
        """

        return con.execute(query).fetchall()


    def _find_trade_breaks(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Compare internal_trades and exchange_drop_copy on exec_id"""

        query = """
            WITH effective_internal AS (
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM internal_trades
                UNION ALL
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM manual_bookings
                WHERE status = 'APPROVED'
            ),
            dedup_exchange AS (
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM exchange_drop_copy
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY exec_id
                    ORDER BY seq_num ASC
                ) = 1
            ),
            compared AS (
                SELECT
                    COALESCE(i.exec_id, e.exec_id) AS exec_id,
                    CASE
                        WHEN i.exec_id IS NULL THEN 'PHANTOM_FILL'
                        WHEN e.exec_id IS NULL THEN 'ORPHAN_ORDER'
                        WHEN i.symbol != e.symbol THEN 'SYMBOL_MISMATCH'
                        WHEN i.side != e.side THEN 'SIDE_MISMATCH'
                        WHEN i.quantity != e.quantity THEN 'QTY_MISMATCH'
                        WHEN ABS(i.price - e.price) > 1e-6 THEN 'PRICE_MISMATCH'
                    END AS break_type,
                    i.symbol AS internal_symbol,
                    e.symbol AS exchange_symbol,
                    i.quantity AS internal_quantity,
                    e.quantity AS exchange_quantity,
                    i.price AS internal_price,
                    e.price AS exchange_price
                FROM effective_internal i
                FULL OUTER JOIN dedup_exchange e
                    ON i.exec_id = e.exec_id
            )
            SELECT *
            FROM compared
            WHERE break_type IS NOT NULL
            ORDER BY break_type, exec_id
        """

        return con.execute(query).fetchall()


    def run(self) -> ReconciliationReport:
        with duckdb.connect(self.db_path, read_only=True) as con:
            return ReconciliationReport(
                duplicates=self._find_duplicates(con),
                trade_breaks=self._find_trade_breaks(con),
            )


def main() -> None:
    reconciler = Reconciler(db_path=DB_PATH)
    report = reconciler.run()
    report.summary()

    triage = BreakTriage(ref_prices=SYMBOLS, db_path=DB_PATH)
    triage.triage_all(report.trade_breaks)

    print("\n===== Post-Triage Verification =====")
    after = reconciler.run()
    after.summary()


if __name__ == "__main__":
    main()