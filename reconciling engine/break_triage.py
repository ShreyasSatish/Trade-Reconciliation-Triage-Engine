from datetime import datetime, timezone
from uuid import uuid4
import duckdb
import logging

class BreakTriage:
    def __init__(self) -> None:
        self.handlers = {
            "ORPHAN_ORDER": self.handle_orphan,
            "PHAMTON_FILL": self.handle_phantom,
            "SYMBOL_MISMATCH": self.handle_symbol_mismatch,
            "QTY_MISMATCH": self.handle_qty_mismatch,
            "PRICE_MISMATCH": self.handle_price_mismatch,
        }

        logging.basicConfig(
            filename="actions.log",
            filemode="w",
            level=logging.INFO,
            format="%(asctime)s | %(levelname)s | %(message)s",
        )

    def handle_orphan(self, con: duckdb.DuckDBPyConnection, break_row: tuple) -> None:
        # Dropped by exchange/lost packet
        exec_id = break_row[0]
        logging.warning(f"[ALERT] Orphan trade detected for exec_id={exec_id} - moving to action")
        logging.info(f"[ACTION] Requesting replay for exec_id={exec_id}")

        try:
            # Fetch original internal trade details
            row = con.execute(
                """
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM internal_trades
                WHERE exec_id = ?
                """,
                [exec_id],
            ).fetchone()

            if not row:
                logging.warning(f"[SKIPPED] Orphan exec_id={exec_id} not found in internal_trades")
                # TODO: Add some logic to handle when trades are missing in both tables
                return

            order_id, exec_id, symbol, side, quantity, price, event_ts = row

            # Add rollback failsafe
            con.execute("BEGIN TRANSACTION")

            # Simulate exchange replay response
            next_seq = con.execute(
                "SELECT COALESCE(MAX(seq_num), 0) + 1 FROM exchange_drop_copy"
            ).fetchone()[0]

            con.execute(
                """
                INSERT INTO exchange_drop_copy
                (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [f"RPL-{uuid4().hex[:8]}", order_id, exec_id, symbol, side, quantity, price, event_ts, next_seq]
            )

            # Record action in `resolution_log`
            con.execute(
                """
                INSERT INTO resolution_log
                (log_id, exec_id, break_type, action_taken, note, resolved_ts)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    f"RES-{uuid4().hex[:8]}",
                    exec_id,
                    "ORPHAN_ORDER",
                    "EXCHANGE_REPLAY",
                    "Simulated drop-copy retransmission request",
                    datetime.now(timezone.utc).replace(tzinfo=None)
                ],
            )

            con.execute("COMMIT")
            logging.info(f"[RESOLVED] Replayed orphan exec_id={exec_id} into exchange_drop_copy (seq_num={next_seq})")

        except duckdb.Error as e:
            # Rollback any changes so database is in previous 'whole' state
            con.execute("ROLLBACK")
            logging.exception(f"[FAILED] Database error resolving orphan exec_id={exec_id}: {e}")

    def handle_phantom(self, con: duckdb.DuckDBPyConnection, break_row: tuple) -> None:
        # Dropped by internal system, queue in manual_bookings for approval
        exec_id = break_row[0]
        logging.warning(f"[ALERT] Phantom fill detected for exec_id={exec_id} - escalating to desk")
        logging.info(f"[ACTION] Adding trade information to manual_bookings table")

        try:
            row = con.execute(
                """
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM exchange_drop_copy
                WHERE exec_id = ?
                """,
                [exec_id],
            ).fetchone()

            if not row:
                logging.warning(f"[SKIPPED] Phantom exec_id={exec_id} not found in exchange_drop_copy")
                return

            order_id, exec_id, symbol, side, quantity, price, event_ts = row

            con.execute("BEGIN TRANSACTION")
            
            con.execute(
                """
                INSERT INTO manual_bookings
                (booking_id, order_id, exec_id, symbol, side, quantity, price, event_ts, status, reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    f"MAN-{uuid4().hex[:8]}",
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

            con.execute(
                """
                INSERT INTO resolution_log
                (log_id, exec_id, break_type, action_taken, note, resolved_ts)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    f"RES-{uuid4().hex[:8]}",
                    exec_id,
                    "PHANTOM_FILL",
                    "ESCALATED_PENDING_BOOKING",
                    "Created PENDING_APPROVAL row in manual_bookings",
                    datetime.now(timezone.utc).replace(tzinfo=None),
                ],
            )

            con.execute("COMMIT")
            logging.info(f"[ESCALATED] Phantom fill exec_id={exec_id} queued in manual_bookings")

        except duckdb.Error as e:
            con.execute("ROLLBACK")
            logging.exception(f"[FAILED] Database error handling phantom exec_id={exec_id}: {e}")

    def handle_symbol_mismatch(
            self,
            con: duckdb.DuckDBPyConnection,
            break_row: tuple,
            ref_prices: dict[str, float],
            tolerance: float = 0.05, # 5% tolerance around prices
        ) -> None:
        exec_id, _, int_symbol, exg_symbol, _, _, int_price, exg_price = break_row
        trade_price = int_price

        logging.warning(f"[ALERT] Symbol mismatch detected for exec_id={exec_id}")
        logging.info(f"[ACTION] Attempting to rectify symbol mismatch")

        int_ref = ref_prices.get(int_symbol)
        exg_ref = ref_prices.get(exg_symbol)

        int_valid = int_ref is not None and abs(trade_price - int_ref) / int_ref <= tolerance
        exg_valid = exg_ref is not None and abs(trade_price - exg_ref) / exg_ref <= tolerance

        if int_valid and not exg_valid:
            note = f"LIKELY_EXG_ERROR (price {trade_price} matches {int_symbol}~{int_ref}, not {exg_symbol}~{exg_ref})"
            action = "REQUEST_EXCHANGE_CORRECTION"

        elif exg_valid and not int_valid:
            note = f"LIKELY_INTERNAL_ERROR (price {trade_price} matches {exg_symbol}~{exg_ref}, not {int_symbol}~{int_ref})"
            action = "CHECK_INTERNAL_SYMBOL_MAP"

        else:
            note = f"AMBIGUOUS (cannot separate {int_symbol} vs {exg_symbol} from price {trade_price})"
            action = "ESCALATE_MANUAL_REVIEW"

        logging.warning(f"[TRIAGE] exec_id={exec_id} | {action} | {note}")

        try:
            row = con.execute(
                 """
                SELECT order_id, exec_id, symbol, side, quantity, price, event_ts
                FROM exchange_drop_copy
                WHERE exec_id = ?
                """,
                [exec_id],
            ).fetchone()
            
            if not row:
                logging.warning(f"[SKIPPED] Symbol mismatch exec_id={exec_id} not found in exchange_drop_copy")
                return

            order_id, exec_id, _, side, quantity, price, event_ts = row

            # Add rollback failsafe
            con.execute("BEGIN TRANSACTION")

            if action == "REQUEST_EXCHANGE_CORRECTION":
                next_seq = con.execute(
                    "SELECT COALESCE(MAX(seq_num), 0) + 1 FROM exchange_drop_copy"
                ).fetchone()[0]
                            
                con.execute(
                    """
                    INSERT INTO exchange_drop_copy
                    (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [f"RPL-{uuid4().hex[:8]}", order_id, exec_id, int_symbol, side, quantity, price, event_ts, next_seq]
                )

            con.execute(
                """
                INSERT INTO resolution_log
                (log_id, exec_id, break_type, action_taken, note, resolved_ts)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    f"RES-{uuid4().hex[:8]}",
                    exec_id,
                    "SYMBOL_MISMATCH",
                    action,
                    note,
                    datetime.now(timezone.utc).replace(tzinfo=None),
                ],
            )

            con.execute("COMMIT")

        except duckdb.Error as e:
            con.execute("ROLLBACK")
            logging.exception(f"Database error resolving symbol mismatch exec_id={exec_id}: {e}")

    def handle_qty_mismatch(self, break_row: tuple) -> None:
        pass

    def handle_price_mismatch(self, break_row: tuple) -> None:
        pass

    def triage_all(self, trade_breaks: list[tuple]) -> None:
        pass
