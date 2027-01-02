from datetime import datetime, timezone
from hashlib import sha256
from collections.abc import Callable
from pathlib import Path
import sys
import duckdb
import logging

import pyarrow as pa
import pyarrow.compute as pc

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from constants import DB_PATH


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("break_triage")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()

    handler = logging.FileHandler("actions.log", mode="a", encoding="utf-8")
    handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    )
    logger.addHandler(handler)
    return logger


class BreakTriage:
    def __init__(
            self,
            ref_prices: dict[str, float],
            tolerance: float = 0.05,
            db_path: str = DB_PATH,
        ) -> None:
        self.handlers = {
            "ORPHAN_ORDER": self.handle_orphan,
            "PHANTOM_FILL": self.handle_phantom,
            "SYMBOL_MISMATCH": self.handle_symbol_mismatch,
            "QTY_MISMATCH": self.handle_qty_mismatch,
            "PRICE_MISMATCH": self.handle_price_mismatch,
        }
        self.ref_prices = ref_prices
        self.tolerance = tolerance
        self.db_path = db_path
        self.logger = setup_logger()

    @staticmethod
    def _make_id(prefix: str, *parts: str) -> str:
        raw = ":".join(parts).encode("utf-8")
        return f"{prefix}-{sha256(raw).hexdigest()[:12]}"

    @staticmethod
    def _filter_untriaged(table: pa.Table) -> pa.Table:
        if table.num_rows == 0:
            return table

        mask = pc.equal(table["status"], "UNTRIAGED")
        return table.filter(mask)

    def _already_logged(
        self,
        con: duckdb.DuckDBPyConnection,
        exec_id: str,
        break_type: str,
    ) -> bool:
        row = con.execute(
            """
            SELECT 1
            FROM resolution_log
            WHERE exec_id = ? AND break_type = ?
            LIMIT 1
            """,
            [exec_id, break_type],
        ).fetchone()

        return row is not None

    def _booking_exists(
        self,
        con: duckdb.DuckDBPyConnection,
        exec_id: str,
    ) -> bool:
        row = con.execute(
            """
            SELECT 1
            FROM manual_bookings
            WHERE exec_id = ?
            LIMIT 1
            """,
            [exec_id],
        ).fetchone()

        return row is not None

    def _is_already_triaged(
        self,
        con: duckdb.DuckDBPyConnection,
        exec_id: str,
        break_type: str,
    ) -> bool:
        already_triaged = self._already_logged(con, exec_id, break_type) or (
            break_type == "PHANTOM_FILL" and self._booking_exists(con, exec_id)
        )
        if already_triaged:
            self.logger.info(f"[SKIPPED] Already triaged {break_type} for exec_id={exec_id}")
        return already_triaged

    def _log_resolution(
        self,
        con: duckdb.DuckDBPyConnection,
        exec_id: str,
        break_type: str,
        action_taken: str,
        note: str,
    ) -> None:
        con.execute(
            """
            INSERT INTO resolution_log
            (log_id, exec_id, break_type, action_taken, note, resolved_ts)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (exec_id, break_type) DO NOTHING
            """,
            [
                self._make_id("RES", exec_id, break_type),
                exec_id,
                break_type,
                action_taken,
                note,
                datetime.now(timezone.utc).replace(tzinfo=None),
            ],
        )

    def _fetch_trade(
        self,
        con: duckdb.DuckDBPyConnection,
        exec_id: str,
        source: str,
    ) -> tuple | None:
        queries = {
            "internal": """
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM internal_trades
                WHERE exec_id = ?
            """,
            "exchange": """
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM exchange_drop_copy
                WHERE exec_id = ?
            """,
        }
        return con.execute(queries[source], [exec_id]).fetchone()

    def _run_transaction(
        self,
        con: duckdb.DuckDBPyConnection,
        operation: Callable[[], None],
        failure_message: str,
    ) -> bool:
        in_tx = False
        try:
            con.execute("BEGIN TRANSACTION")
            in_tx = True
            operation()
            con.execute("COMMIT")
            return True
        except duckdb.Error as e:
            if in_tx:
                con.execute("ROLLBACK")
            self.logger.exception(f"{failure_message}: {e}")
            return False

    def _log_resolution_in_transaction(
        self,
        con: duckdb.DuckDBPyConnection,
        exec_id: str,
        break_type: str,
        action_taken: str,
        note: str,
        failure_message: str,
    ) -> bool:
        def log_resolution() -> None:
            self._log_resolution(
                con=con,
                exec_id=exec_id,
                break_type=break_type,
                action_taken=action_taken,
                note=note,
            )

        return self._run_transaction(con, log_resolution, failure_message)

    def handle_duplicate(self, con: duckdb.DuckDBPyConnection, dup_row: tuple) -> None:
        exec_id, occurrences = dup_row["exec_id"], dup_row["occurrences"]

        if self._is_already_triaged(con, exec_id, "DUPLICATE"):
            return

        note = f"Exchange feed delivered {occurrences} rows for exec_id={exec_id}"
        self.logger.warning(f"[ALERT] Duplicate execution detected | {note}")

        self._log_resolution_in_transaction(
            con=con,
            exec_id=exec_id,
            break_type="DUPLICATE",
            action_taken="ESCALATED_DUPLICATE_EXEC",
            note=note,
            failure_message=f"[FAILED] Database error logging duplicate exec_id={exec_id}",
        )

    def handle_seq_gap(self, con: duckdb.DuckDBPyConnection, gap_row: tuple) -> None:
        missing_from, missing_to, gap_size = gap_row["missing_from"], gap_row["missing_to"], gap_row["gap_size"]
        gap_key = f"SEQ-{missing_from}..{missing_to}"

        if self._is_already_triaged(con, gap_key, "SEQ_GAP"):
            return

        note = f"Missing exchange seq_num range {missing_from}..{missing_to} (count={gap_size})"
        self.logger.warning(f"[ALERT] Sequence gap detected | {note}")

        self._log_resolution_in_transaction(
            con=con,
            exec_id=gap_key,
            break_type="SEQ_GAP",
            action_taken="EXCHANGE_GAP_ACKNOWLEDGED",
            note=note,
            failure_message=f"[FAILED] Database error logging seq gap {gap_key}",
        )

    def handle_orphan(self, con: duckdb.DuckDBPyConnection, break_row: tuple) -> None:
        # Dropped by exchange/lost packet
        exec_id = break_row["exec_id"]

        if self._is_already_triaged(con, exec_id, "ORPHAN_ORDER"):
            return

        self.logger.warning(f"[ALERT] Orphan trade detected for exec_id={exec_id} - moving to action")
        self.logger.info(f"[ACTION] Requesting replay for exec_id={exec_id}")

        try:
            # Fetch original internal trade details
            row = self._fetch_trade(con, exec_id, "internal")

            if not row:
                self.logger.warning(f"[SKIPPED] Orphan exec_id={exec_id} not found in internal_trades")
                # TODO: Add some logic to handle when trades are missing in both tables
                return

            order_id, exec_id, symbol, side, quantity, price, event_ts = row

            def mock_exchange_reply() -> None:
                # Simulation only: mock the exchange responding to the replay request by inserting
                # the original internal trade into exchange_drop_copy. This is not real
                # reconciliation behaviour; it makes an immediate second Reconciler().run()
                # show zero orphans for this exec_id.
                
                # Check that we haven't already inserted into the exchange
                # as someone could clear the action logs and we then insert a duplicate
                exists_on_exg = con.execute(
                    "SELECT 1 FROM exchange_drop_copy WHERE exec_id = ? LIMIT 1",
                    [exec_id]
                ).fetchone()
                if exists_on_exg:
                    self.logger.info(f"[SKIPPED] exec_id={exec_id} already present on exchange_drop_copy")
                    return

                next_seq = con.execute(
                    "SELECT COALESCE(MAX(seq_num), 0) + 1 FROM exchange_drop_copy"
                ).fetchone()[0]

                con.execute(
                    """
                    INSERT INTO exchange_drop_copy
                    (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        self._make_id("RPL", exec_id),
                        order_id,
                        exec_id,
                        symbol,
                        side,
                        quantity,
                        price,
                        event_ts,
                        next_seq,
                    ],
                )
                self._log_resolution(
                    con=con,
                    exec_id=exec_id,
                    break_type="ORPHAN_ORDER",
                    action_taken="EXCHANGE_REPLAY",
                    note="Simulated drop-copy retransmission request",
                )

            resolved = self._run_transaction(
                con,
                mock_exchange_reply,
                f"[FAILED] Database error resolving orphan exec_id={exec_id}",
            )

            if resolved:
                self.logger.info(f"[RESOLVED] Mock exchange replay inserted for orphan exec_id={exec_id}")

        except duckdb.Error as e:
            self.logger.exception(f"[FAILED] Database error resolving orphan exec_id={exec_id}: {e}")

    def handle_phantom(self, con: duckdb.DuckDBPyConnection, break_row: tuple) -> None:
        # Dropped by internal system, queue in manual_bookings for approval
        exec_id = break_row["exec_id"]

        if self._is_already_triaged(con, exec_id, "PHANTOM_FILL"):
            return

        self.logger.warning(f"[ALERT] Phantom fill detected for exec_id={exec_id} - escalating to desk")
        self.logger.info(f"[ACTION] Adding trade information to manual_bookings table")

        try:
            row = self._fetch_trade(con, exec_id, "exchange")

            if not row:
                self.logger.warning(f"[SKIPPED] Phantom exec_id={exec_id} not found in exchange_drop_copy")
                return

            order_id, exec_id, symbol, side, quantity, price, event_ts = row

            def add_manual_booking() -> None:
                con.execute(
                    """
                    INSERT INTO manual_bookings
                    (booking_id, order_id, exec_id, symbol, side, quantity, price, event_ts, status, reason)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (exec_id, reason) DO NOTHING
                    """,
                    [
                        self._make_id("MAN", exec_id),
                        order_id,
                        exec_id,
                        symbol,
                        side,
                        quantity,
                        price,
                        event_ts,
                        "PENDING_APPROVAL",
                        "Phantom fill on exchange drop-copy; awaiting desk sign-off",
                    ],
                )
                self._log_resolution(
                    con=con,
                    exec_id=exec_id,
                    break_type="PHANTOM_FILL",
                    action_taken="ESCALATED_PENDING_BOOKING",
                    note="Created PENDING_APPROVAL row in manual_bookings",
                )

            resolved = self._run_transaction(
                con,
                add_manual_booking,
                f"[FAILED] Database error handling phantom exec_id={exec_id}",
            )
            if resolved:
                self.logger.info(f"[ESCALATED] Phantom fill exec_id={exec_id} queued in manual_bookings")

        except duckdb.Error as e:
            self.logger.exception(f"[FAILED] Database error handling phantom exec_id={exec_id}: {e}")

    def handle_symbol_mismatch(
            self,
            con: duckdb.DuckDBPyConnection,
            break_row: tuple,
        ) -> None:
        exec_id = break_row["exec_id"]
        int_symbol = break_row["internal_symbol"]
        exg_symbol = break_row["exchange_symbol"]
        int_price = break_row["internal_price"]

        if self._is_already_triaged(con, exec_id, "SYMBOL_MISMATCH"):
            return

        trade_price = int_price

        self.logger.warning(f"[ALERT] Symbol mismatch detected for exec_id={exec_id}")
        self.logger.info(f"[ACTION] Attempting to rectify symbol mismatch")

        int_ref = self.ref_prices.get(int_symbol)
        exg_ref = self.ref_prices.get(exg_symbol)

        int_valid = int_ref is not None and abs(trade_price - int_ref) / int_ref <= self.tolerance
        exg_valid = exg_ref is not None and abs(trade_price - exg_ref) / exg_ref <= self.tolerance

        if int_valid and not exg_valid:
            note = f"LIKELY_EXG_ERROR (price {trade_price} matches {int_symbol}~{int_ref}, not {exg_symbol}~{exg_ref})"
            action = "REQUEST_EXCHANGE_CORRECTION"

        elif exg_valid and not int_valid:
            note = f"LIKELY_INTERNAL_ERROR (price {trade_price} matches {exg_symbol}~{exg_ref}, not {int_symbol}~{int_ref})"
            action = "CHECK_INTERNAL_SYMBOL_MAP"

        else:
            note = f"AMBIGUOUS (cannot separate {int_symbol} vs {exg_symbol} from price {trade_price})"
            action = "ESCALATE_MANUAL_REVIEW"

        self.logger.warning(f"[TRIAGE] exec_id={exec_id} | {action} | {note}")

        try:
            row = self._fetch_trade(con, exec_id, "exchange")
            
            if not row:
                self.logger.warning(f"[SKIPPED] Symbol mismatch exec_id={exec_id} not found in exchange_drop_copy")
                return

            self._log_resolution_in_transaction(
                con=con,
                exec_id=exec_id,
                break_type="SYMBOL_MISMATCH",
                action_taken=action,
                note=note,
                failure_message=f"Database error resolving symbol mismatch exec_id={exec_id}",
            )

        except duckdb.Error as e:
            self.logger.exception(f"Database error resolving symbol mismatch exec_id={exec_id}: {e}")

    def handle_qty_mismatch(self, con: duckdb.DuckDBPyConnection, break_row: tuple) -> None:
        exec_id = break_row["exec_id"]
        int_qty = break_row["internal_quantity"]
        exg_qty = break_row["exchange_quantity"]

        if self._is_already_triaged(con, exec_id, "QTY_MISMATCH"):
            return

        diff = int_qty - exg_qty
        note = f"int_qty={int_qty}, exg_qty={exg_qty} (diff={diff}); check for missing partial fill"
        self.logger.warning(f"[ALERT] Quantity mismatch for exec_id={exec_id} | {note}")

        resolved = self._log_resolution_in_transaction(
            con=con,
            exec_id=exec_id,
            break_type="QTY_MISMATCH",
            action_taken="ESCALATED_CHECK_PARTIAL_FILLS",
            note=note,
            failure_message=f"[FAILED] Database error resolving qty mismatch exec_id={exec_id}",
        )

        if resolved:
            self.logger.info(f"[LOGGED] Quantity mismatch escalated for exec_id={exec_id}")

    def handle_price_mismatch(self, con: duckdb.DuckDBPyConnection, break_row: tuple) -> None:
        exec_id = break_row["exec_id"]
        int_price = break_row["internal_price"]
        exg_price = break_row["exchange_price"]

        if self._is_already_triaged(con, exec_id, "PRICE_MISMATCH"):
            return

        diff = round(int_price - exg_price, 4)
        note = f"int_price={int_price}, exg_price={exg_price} (diff={diff}); check rounding or FX conversion"
        self.logger.warning(f"[ALERT] Price mismatch for exec_id={exec_id} | {note}")

        resolved = self._log_resolution_in_transaction(
            con=con,
            exec_id=exec_id,
            break_type="PRICE_MISMATCH",
            action_taken="ESCALATED_CHECK_PRICING",
            note=note,
            failure_message=f"[FAILED] Database error resolving price mismatch exec_id={exec_id}",
        )

        if resolved:
            self.logger.info(f"[LOGGED] Price mismatch escalated for exec_id={exec_id}")
        

    def triage_all(
            self,
            trade_breaks: list[tuple],
            duplicates: list[tuple] | None = None,
            seq_gaps: list[tuple] | None = None,
        ) -> None:
        open_breaks = self._filter_untriaged(trade_breaks)
        open_dups = self._filter_untriaged(duplicates) if duplicates is not None else None
        open_gaps = self._filter_untriaged(seq_gaps) if seq_gaps is not None else None

        total_open = (
            open_breaks.num_rows
            + (open_dups.num_rows if open_dups is not None else 0)
            + (open_gaps.num_rows if open_gaps is not None else 0)
        )

        if total_open == 0:
            self.logger.info("[OK] No untraiged breaks, duplicates, or sequence gaps")
            return

        with duckdb.connect(self.db_path) as con:
            for row in open_breaks.to_pylist():
                break_type = row["break_type"]
                handler = self.handlers.get(break_type)
                if handler:
                    handler(con, row)
                else:
                    self.logger.error(f"[UNHANDLED] Unknown break_type={break_type} | row={row}")

            if open_dups is not None:
                for dup_row in open_dups.to_pylist():
                    self.handle_duplicate(con, dup_row)

            if open_gaps is not None:
                for gap_row in open_gaps.to_pylist():
                    self.handle_seq_gap(con, gap_row)
