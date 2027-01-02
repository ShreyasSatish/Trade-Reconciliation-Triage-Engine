from dataclasses import dataclass
from pathlib import Path
import sys

import pyarrow as pa

from reconciling_engine.break_triage import BreakTriage
from reconciling_engine.reconciliation_report import ReconciliationReport

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from constants import DB_PATH, SYMBOLS
import duckdb


class Reconciler:
    def __init__(self, db_path: str = DB_PATH) -> None:
        self.db_path = db_path


    def _find_seq_gaps(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Detect missing sequence numbers on the exchange drop-copy feed."""

        query = """
            WITH latest_resolution AS (
                SELECT exec_id, break_type, action_taken
                FROM resolution_log
                WHERE break_type = 'SEQ_GAP'
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY exec_id, break_type
                    ORDER BY resolved_ts DESC
                ) = 1
            ),
            ordered_seq AS (
                SELECT
                    seq_num,
                    LAG(seq_num) OVER (ORDER BY seq_num) AS prev_seq
                FROM exchange_drop_copy
            ),
            gaps AS (
                SELECT
                    prev_seq + 1 AS missing_from,
                    seq_num - 1 AS missing_to,
                    seq_num - prev_seq - 1 AS gap_size
                FROM ordered_seq
                WHERE prev_seq IS NOT NULL
                  AND seq_num - prev_seq > 1
            )
            SELECT
                g.missing_from,
                g.missing_to,
                g.gap_size,
                COALESCE(r.action_taken, 'UNTRIAGED') AS status
            FROM gaps g
            LEFT JOIN latest_resolution r
                ON r.exec_id = 'SEQ-' || g.missing_from || '..' || g.missing_to
            ORDER BY status, g.missing_from
        """

        return con.execute(query).fetch_arrow_table()


    def _find_position_breaks(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Compare net signed position and notional exposure per symbol."""

        query = """
            WITH effective_internal AS (
                SELECT symbol, side, quantity, price
                FROM internal_trades
                UNION ALL
                SELECT symbol, side, quantity, price
                FROM manual_bookings
                WHERE status = 'APPROVED'
            ),
            dedup_exchange AS (
                SELECT symbol, side, quantity, price
                FROM exchange_drop_copy
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY exec_id
                    ORDER BY seq_num ASC
                ) = 1
            ),
            int_pos AS (
                SELECT
                    symbol,
                    SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) AS net_qty,
                    SUM(CASE WHEN side = 'BUY' THEN quantity * price ELSE -quantity * price END) AS net_notional
                FROM effective_internal
                GROUP BY symbol
            ),
            exg_pos AS (
                SELECT
                    symbol,
                    SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) AS net_qty,
                    SUM(CASE WHEN side = 'BUY' THEN quantity * price ELSE -quantity * price END) AS net_notional
                FROM dedup_exchange
                GROUP BY symbol
            )
            SELECT
                COALESCE(i.symbol, e.symbol) AS symbol,
                COALESCE(i.net_qty, 0) AS internal_qty,
                COALESCE(e.net_qty, 0) AS exchange_qty,
                COALESCE(i.net_qty, 0) - COALESCE(e.net_qty, 0) AS qty_diff,
                ROUND(COALESCE(i.net_notional, 0), 2) AS internal_notional,
                ROUND(COALESCE(e.net_notional, 0), 2) AS exchange_notional,
                ROUND(COALESCE(i.net_notional, 0) - COALESCE(e.net_notional, 0), 2) AS notional_diff
            FROM int_pos i
            FULL OUTER JOIN exg_pos e
                ON i.symbol = e.symbol
            WHERE COALESCE(i.net_qty, 0) != COALESCE(e.net_qty, 0)
                OR ABS(COALESCE(i.net_notional, 0) - COALESCE(e.net_notional, 0)) > 0.01
            ORDER BY ABS(COALESCE(i.net_notional, 0) - COALESCE(e.net_notional, 0)) DESC
        """

        return con.execute(query).fetch_arrow_table()


    def _find_duplicates(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Find any exec_id that appears more than once on an exchange feed"""

        query = """
            WITH latest_resolution AS (
                SELECT exec_id, break_type, action_taken
                FROM resolution_log
                WHERE break_type = 'DUPLICATE'
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY exec_id, break_type
                    ORDER BY resolved_ts DESC
                ) = 1
            ),
            dups AS (
                SELECT exec_id, COUNT(*) AS occurrences
                FROM exchange_drop_copy
                GROUP BY exec_id
                HAVING COUNT(*) > 1
            )
            SELECT
                d.exec_id,
                d.occurrences,
                COALESCE(r.action_taken, 'UNTRIAGED') AS status
            FROM dups d
            LEFT JOIN latest_resolution r
                ON r.exec_id = d.exec_id
            ORDER BY status, d.exec_id
        """

        return con.execute(query).fetch_arrow_table()


    def _find_trade_breaks(self, con: duckdb.DuckDBPyConnection) -> list[tuple]:
        """Compare effective internal trades against deduplicated exchange drop-copy"""

        query = """
            WITH latest_resolution AS (
                SELECT exec_id, break_type, action_taken
                FROM resolution_log
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY exec_id, break_type
                    ORDER BY resolved_ts DESC
                ) = 1
            ),
            effective_internal AS (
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
            SELECT
                c.*,
                COALESCE(r.action_taken, 'UNTRIAGED') AS status
            FROM compared c
            LEFT JOIN latest_resolution r
                ON r.exec_id = c.exec_id
               AND r.break_type = c.break_type
            WHERE c.break_type IS NOT NULL
            ORDER BY status, c.break_type, c.exec_id
        """

        return con.execute(query).fetch_arrow_table()


    def run(self) -> ReconciliationReport:
        with duckdb.connect(self.db_path, read_only=True) as con:
            return ReconciliationReport(
                duplicates=self._find_duplicates(con),
                trade_breaks=self._find_trade_breaks(con),
                seq_gaps=self._find_seq_gaps(con),
                position_breaks=self._find_position_breaks(con),
            )


def main() -> None:
    reconciler = Reconciler(db_path=DB_PATH)
    report = reconciler.run()
    report.summary()

    triage = BreakTriage(ref_prices=SYMBOLS, db_path=DB_PATH)
    triage.triage_all(
        trade_breaks=report.trade_breaks,
        duplicates=report.duplicates,
        seq_gaps=report.seq_gaps,
    )

    print("\n===== Post-Triage Verification =====")
    after = reconciler.run()
    after.summary()


if __name__ == "__main__":
    main()