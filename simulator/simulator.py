from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
import duckdb

from models import ExchangeDropCopy, InternalTrade

DB_PATH = "trades/trades.duckdb"
SCHEMA_PATH = Path("schema/trade_schema.sql")


def init_db(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(SCHEMA_PATH.read_text())


def create_clean_trade(seq_num: int) -> tuple[InternalTrade, ExchangeDropCopy]:
    order_id = f"ORD-{uuid4().hex[:8]}"
    exec_id = f"EXEC-{uuid4().hex[:8]}"
    ts = datetime.now(timezone.utc).replace(tzinfo=None)

    common_fields = {
        "order_id": order_id,
        "exec_id": exec_id,
        "symbol": "AAPL",
        "side": "BUY",
        "quantity": 100,
        "price": 185.50,
        "event_ts": ts
    }

    internal = InternalTrade(
        event_id=f"INT-{uuid4().hex[:8]}",
        **common_fields
    )
    exchange = ExchangeDropCopy(
        event_id=f"EXG-{uuid4().hex[:8]}",
        seq_num=seq_num,
        **common_fields
    )

    return internal, exchange

def insert_trades(
    con: duckdb.DuckDBPyConnection,
    internal: InternalTrade,
    exchange: ExchangeDropCopy
) -> None:
    con.execute(
        """
        INSERT INTO internal_trades
        (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            internal.event_id,
            internal.order_id,
            internal.exec_id,
            internal.symbol,
            internal.side,
            internal.quantity,
            internal.price,
            internal.event_ts,
        ],
    )

    con.execute(
        """
        INSERT INTO exchange_drop_copy
        (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            exchange.event_id,
            exchange.order_id,
            exchange.exec_id,
            exchange.symbol,
            exchange.side,
            exchange.quantity,
            exchange.price,
            exchange.event_ts,
            exchange.seq_num,
        ],
    )

def main() -> None:
    with duckdb.connect(DB_PATH) as con:
        init_db(con)
        internal, exchange = create_clean_trade(seq_num=1)
        insert_trades(con, internal, exchange)

        print("Internal:", con.execute("SELECT * FROM internal_trades").fetchall())
        print("Exchange:", con.execute("SELECT * FROM exchange_drop_copy").fetchall())

if __name__ == "__main__":
    main()