from datetime import datetime
from pathlib import Path
import sys
from unittest.mock import patch

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "simulator"))
sys.path.insert(0, str(ROOT / "reconciling_engine"))

from constants import SCHEMA_PATH, SYMBOLS
from reconciling_engine.reconciler import Reconciler
from reconciling_engine.break_triage import BreakTriage

TS = datetime(2027, 1, 2, 10, 0, 0)

# ---------
# Helpers
# ---------

def insert_internal(
    con: duckdb.DuckDBPyConnection,
    event_id: str,
    order_id: str,
    exec_id: str,
    symbol: str = "AAPL",
    side: str = "BUY",
    quantity: int = 100,
    price: float = 150.00,
    event_ts: datetime = TS,
) -> None:
    con.execute(
        """
        INSERT INTO internal_trades
        (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [event_id, order_id, exec_id, symbol, side, quantity, price, event_ts],
    )

def insert_exchange(
    con: duckdb.DuckDBPyConnection,
    event_id: str,
    order_id: str,
    exec_id: str,
    symbol: str = "AAPL",
    side: str = "BUY",
    quantity: int = 100,
    price: float = 150.00,
    event_ts: datetime = TS,
    seq_num: int = 1,
) -> None:
    con.execute(
        """
        INSERT INTO exchange_drop_copy
        (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num],
    )


@pytest.fixture
def mem_con() -> duckdb.DuckDBPyConnection:
    """Fast in-memory DuckDB connection initialised within the project schema"""
    con = duckdb.connect(":memory:")
    con.execute(SCHEMA_PATH.read_text())
    yield con
    con.close()

@pytest.fixture
def temp_db_path(tmp_path: Path) -> str:
    """Isolated temp file DB so Reconciler.run() and BreakTriage.triage_all() share state"""
    db_path = str(tmp_path / "test_trades.duckdb")
    with duckdb.connect(db_path) as con:
        con.execute(SCHEMA_PATH.read_text())
    return db_path

@pytest.fixture
def reconciler(temp_db_path: Path) -> Reconciler:
    return Reconciler(db_path = temp_db_path)

@pytest.fixture
def triage(temp_db_path: Path) -> BreakTriage:
    return BreakTriage(ref_prices=SYMBOLS, tolerance=0.05, db_path=temp_db_path)


# ----------------------------
# Reconciler Detection Tests
# ----------------------------

def test_clean_trades_produce_no_breaks(mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler):
    insert_internal(mem_con, "INT-1", "ORD-1", "EXEC-1", "AAPL", "BUY", 100, 150.00)
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-1", "AAPL", "BUY", 100, 150.00, seq_num=1)

    assert reconciler._find_trade_breaks(mem_con).num_rows == 0
    assert reconciler._find_duplicates(mem_con).num_rows == 0
    assert reconciler._find_seq_gaps(mem_con).num_rows == 0
    assert reconciler._find_position_breaks(mem_con).num_rows == 0

@pytest.mark.parametrize(
    "break_type, int_kwargs, exg_kwargs",
    [
        (
            "SYMBOL_MISMATCH",
            {"symbol": "AAPL"},
            {"symbol": "MSFT"},
        ),
        (
            "QTY_MISMATCH",
            {"quantity": 100},
            {"quantity": 50},
        ),
        (
            "PRICE_MISMATCH",
            {"price": 150.00},
            {"price": 150.05},
        ),
    ],
)

def test_field_level_trade_breaks(
    mem_con: duckdb.DuckDBPyConnection,
    reconciler: Reconciler,
    break_type: str,
    int_kwargs: dict,
    exg_kwargs: dict,
):
    insert_internal(mem_con, "INT-1", "ORD-1", "EXEC-1", **int_kwargs)
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-1", seq_num=1, **exg_kwargs)

    breaks = reconciler._find_trade_breaks(mem_con).to_pylist()
    assert len(breaks) == 1
    assert breaks[0]["exec_id"] == "EXEC-1"
    assert breaks[0]["break_type"] == break_type
    assert breaks[0]["status"] == "UNTRIAGED"

def test_orphan_order_detected(mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler):
    insert_internal(mem_con, "INT-1", "ORD-1", "EXEC-ORPHAN")

    breaks = reconciler._find_trade_breaks(mem_con).to_pylist()
    assert len(breaks) == 1
    assert breaks[0]["break_type"] == "ORPHAN_ORDER"
    assert breaks[0]["exec_id"] == "EXEC-ORPHAN"

def test_phantom_fill_detected(mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler):
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-PHANTOM", seq_num=1)

    breaks = reconciler._find_trade_breaks(mem_con).to_pylist()
    assert len(breaks) == 1
    assert breaks[0]["break_type"] == "PHANTOM_FILL"
    assert breaks[0]["exec_id"] == "EXEC-PHANTOM"


def test_duplicate_detected(mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler):
    insert_internal(mem_con, "INT-1", "ORD-1", "EXEC-DUP")
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-DUP", seq_num=1)
    insert_exchange(mem_con, "EXG-2", "ORD-1", "EXEC-DUP", seq_num=2)

    dups = reconciler._find_duplicates(mem_con).to_pylist()
    assert len(dups) == 1
    assert dups[0]["exec_id"] == "EXEC-DUP"
    assert dups[0]["occurrences"] == 2
    assert dups[0]["status"] == "UNTRIAGED"


def test_seq_gap_detected(mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler):
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-1", seq_num=1)
    insert_exchange(mem_con, "EXG-4", "ORD-4", "EXEC-4", seq_num=4)

    gaps = reconciler._find_seq_gaps(mem_con).to_pylist()
    assert len(gaps) == 1
    assert gaps[0]["missing_from"] == 2
    assert gaps[0]["missing_to"] == 3
    assert gaps[0]["gap_size"] == 2
    assert gaps[0]["status"] == "UNTRIAGED"


def test_position_breaks_signed_qty_and_notional(
    mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler
):
    # Internal: BUY 100 @ 150 (+15,000), SELL 40 @ 150 (-6,000) -> net +60, +9,000
    insert_internal(mem_con, "INT-1", "ORD-1", "EXEC-1", "AAPL", "BUY", 100, 150.0)
    insert_internal(mem_con, "INT-2", "ORD-2", "EXEC-2", "AAPL", "SELL", 40, 150.0)
    # Exchange missing the SELL -> net +100, +15,000
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-1", "AAPL", "BUY", 100, 150.0, seq_num=1)

    pos = reconciler._find_position_breaks(mem_con).to_pylist()
    assert len(pos) == 1
    assert pos[0]["symbol"] == "AAPL"
    assert pos[0]["internal_qty"] == 60
    assert pos[0]["exchange_qty"] == 100
    assert pos[0]["qty_diff"] == -40
    assert pos[0]["notional_diff"] == -6000.0


# ---------------------------------
# Maker-Checker Approval Workflow
# ---------------------------------

def test_maker_checker_approval_clears_phantom_and_position_break(
    mem_con: duckdb.DuckDBPyConnection, reconciler: Reconciler
):
    # Phantom fill
    insert_exchange(mem_con, "EXG-1", "ORD-1", "EXEC-PH", "AAPL", "BUY", 100, 150.0, seq_num=1)

    # Queue in manual_bookings as PENDING_APPROVAL
    mem_con.execute(
        """
        INSERT INTO manual_bookings
        (booking_id, order_id, exec_id, symbol, side, quantity, price, event_ts, status, reason)
        VALUES ('MAN-1', 'ORD-1', 'EXEC-PH', 'AAPL', 'BUY', 100, 150.0, ?, 'PENDING_APPROVAL', 'Phantom fill')
        """,
        [TS],
    )

    # Still a break while PENDING_APPROVAL
    assert reconciler._find_trade_breaks(mem_con).num_rows == 1
    assert reconciler._find_position_breaks(mem_con).num_rows == 1

    # Approve
    mem_con.execute("UPDATE manual_bookings SET status = 'APPROVED' WHERE booking_id = 'MAN-1'")

    # Now cleared in both trade breaks and net position
    assert reconciler._find_trade_breaks(mem_con).num_rows == 0
    assert reconciler._find_position_breaks(mem_con).num_rows == 0


# ---------------------------
# Transaction Rollback Test
# ---------------------------

def test_run_transaction_rolls_back_on_error(
    mem_con: duckdb.DuckDBPyConnection, triage: BreakTriage
):
    def failing_op() -> None:
        mem_con.execute(
            """
            INSERT INTO resolution_log
            (log_id, exec_id, break_type, action_taken, note, resolved_ts)
            VALUES ('RES-ROLL', 'EXEC-X', 'ORPHAN_ORDER', 'EXCHANGE_REPLAY', 'test', ?)
            """,
            [TS],
        )
        # Trigger DuckDB error inside transaction
        mem_con.execute("INSERT INTO nonexistent_table VALUES (1)")

    ok = triage._run_transaction(mem_con, failing_op, "Rollback test")

    assert ok is False
    count = mem_con.execute("SELECT COUNT(*) FROM resolution_log WHERE log_id = 'RES-ROLL'").fetchone()[0]
    assert count == 0


# ---------------------------------------
# Triage and Idempotency on Repeat Runs
# ---------------------------------------

def test_triage_all_is_idempotent(
    temp_db_path: str, reconciler: Reconciler, triage: BreakTriage
):
    with duckdb.connect(temp_db_path) as con:
        # Orphan
        insert_internal(con, "INT-ORPH", "ORD-1", "EXEC-ORPH", "AAPL", "BUY", 10, 150.0)
        # Phantom
        insert_exchange(con, "EXG-PH", "ORD-2", "EXEC-PH", "MSFT", "SELL", 20, 400.0, seq_num=1)
        # Duplicate (also creates seq jump to 3)
        insert_internal(con, "INT-DUP", "ORD-3", "EXEC-DUP", "AAPL", "BUY", 10, 150.0)
        insert_exchange(con, "EXG-DUP1", "ORD-3", "EXEC-DUP", "AAPL", "BUY", 10, 150.0, seq_num=3)
        insert_exchange(con, "EXG-DUP2", "ORD-3", "EXEC-DUP", "AAPL", "BUY", 10, 150.0, seq_num=4)
        # Price mismatch
        insert_internal(con, "INT-PRC", "ORD-4", "EXEC-PRC", "AAPL", "BUY", 10, 150.00)
        insert_exchange(con, "EXG-PRC", "ORD-4", "EXEC-PRC", "AAPL", "BUY", 10, 150.05, seq_num=5)

    report = reconciler.run()

    # First triage pass
    triage.triage_all(report.trade_breaks, report.duplicates, report.seq_gaps)
    with duckdb.connect(temp_db_path, read_only=True) as con:
        counts_first = {
            tbl: con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            for tbl in ("exchange_drop_copy", "resolution_log", "manual_bookings")
        }

    # Repeat pass with same stale report
    triage.triage_all(report.trade_breaks, report.duplicates, report.seq_gaps)
    with duckdb.connect(temp_db_path, read_only=True) as con:
        counts_second = {
            tbl: con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            for tbl in ("exchange_drop_copy", "resolution_log", "manual_bookings")
        }

    assert counts_first == counts_second
    # Orphan replayed into exchange_drop_copy, phantom queued in manual_bookings
    assert counts_first["manual_bookings"] == 1
    assert counts_first["resolution_log"] == 5  # orphan, phantom, price, duplicate, seq_gap