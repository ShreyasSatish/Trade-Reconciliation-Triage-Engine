from datetime import datetime, timezone
from pathlib import Path
from hashlib import sha256
import sys
import duckdb
import random
import logging
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from constants import (
    DB_PATH,
    DROP_EXCHANGE_RATE,
    DROP_INTERNAL_RATE,
    DUPLICATE_RATE,
    PRICE_MISMATCH_RATE,
    QTY_MISMATCH_RATE,
    SCHEMA_PATH,
    SYMBOLS,
    SYMBOL_MISMATCH_EXCHANGE_RATE,
    SYMBOL_MISMATCH_INTERNAL_RATE,
)
from models import ExchangeDropCopy, InternalTrade

random.seed(42)

logging.basicConfig(
    filename="faults.log",
    filemode="w",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


def make_id(prefix: str, *parts: str) -> str:
    raw = ":".join(parts).encode("utf-8")
    return f"{prefix}-{sha256(raw).hexdigest()[:12]}"


def init_db(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("DROP TABLE IF EXISTS internal_trades")
    con.execute("DROP TABLE IF EXISTS exchange_drop_copy")
    con.execute("DROP TABLE IF EXISTS resolution_log")
    con.execute("DROP TABLE IF EXISTS manual_bookings")
    con.execute(SCHEMA_PATH.read_text())


def create_trades(seq_num: int) -> tuple[InternalTrade, ExchangeDropCopy]:
    order_id = make_id("ORD", str(seq_num))
    exec_id = make_id("EXEC", str(seq_num))
    ts = datetime.now(timezone.utc).replace(tzinfo=None)
    symbol = random.choice(list(SYMBOLS.keys()))
    quantity = random.randrange(10, 501, 10)
    price = round(SYMBOLS[symbol] * random.uniform(0.99, 1.01), 2)

    common_fields = {
        "order_id": order_id,
        "exec_id": exec_id,
        "symbol": symbol,
        "side": random.choice(["BUY", "SELL"]),
        "quantity": quantity,
        "price": price,
        "event_ts": ts
    }

    internal = InternalTrade(
        event_id=make_id("INT", str(seq_num)),
        **common_fields
    )
    exchange = ExchangeDropCopy(
        event_id=make_id("EXG", str(seq_num)),
        seq_num=seq_num,
        **common_fields
    )

    return internal, exchange


def insert_trades(
    con: duckdb.DuckDBPyConnection,
    internal: InternalTrade | None = None,
    exchange: ExchangeDropCopy | None = None
) -> None:
    if internal is not None:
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

    if exchange is not None:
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


def _to_internal_row(trade: InternalTrade) -> tuple:
    return (
        trade.event_id,
        trade.order_id,
        trade.exec_id,
        trade.symbol,
        trade.side,
        trade.quantity,
        trade.price,
        trade.event_ts,
    )


def _to_exchange_row(trade: ExchangeDropCopy) -> tuple:
    return (
        trade.event_id,
        trade.order_id,
        trade.exec_id,
        trade.symbol,
        trade.side,
        trade.quantity,
        trade.price,
        trade.event_ts,
        trade.seq_num,
    )


def _bulk_insert(
    con: duckdb.DuckDBPyConnection,
    internal_cols: dict[str, list],
    exchange_cols: dict[str, list],
) -> None:
    con.execute("BEGIN TRANSACTION")

    if internal_cols["event_id"]:
        internal_tbl = pa.table(internal_cols)
        con.register("tmp_internal", internal_tbl)
        con.execute("INSERT INTO internal_trades SELECT * FROM tmp_internal")
        con.unregister("tmp_internal")

    if exchange_cols["event_id"]:
        exchange_tbl = pa.table(exchange_cols)
        con.register("tmp_exchange", exchange_tbl)
        con.execute("INSERT INTO exchange_drop_copy SELECT * FROM tmp_exchange")
        con.unregister("tmp_exchange")

    con.execute("COMMIT")


def _append_internal(
    cols: dict[str, list],
    trade: tuple,
) -> None:
    (
        event_id, order_id, exec_id, symbol,
        side, quantity, price, event_ts
    ) = trade

    cols["event_id"].append(event_id)
    cols["order_id"].append(order_id)
    cols["exec_id"].append(exec_id)
    cols["symbol"].append(symbol)
    cols["side"].append(side)
    cols["quantity"].append(quantity)
    cols["price"].append(price)
    cols["event_ts"].append(event_ts)


def _append_exchange(
    cols: dict[str, list],
    trade: tuple,
) -> None:
    (
        event_id, order_id, exec_id, symbol,
        side, quantity, price, event_ts, seq_num
    ) = trade
    
    cols["event_id"].append(event_id)
    cols["order_id"].append(order_id)
    cols["exec_id"].append(exec_id)
    cols["symbol"].append(symbol)
    cols["side"].append(side)
    cols["quantity"].append(quantity)
    cols["price"].append(price)
    cols["event_ts"].append(event_ts)
    cols["seq_num"].append(seq_num)


def generate_batch(
    con: duckdb.DuckDBPyConnection,
    num_trades: int,
    log_faults: bool = False,
    fast_mode: bool = False,
) -> None:
    internal_cols = {
        "event_id": [], "order_id": [], "exec_id": [], "symbol": [],
        "side": [], "quantity": [], "price": [], "event_ts": [],
    }
    exchange_cols = {
        "event_id": [], "order_id": [], "exec_id": [], "symbol": [],
        "side": [], "quantity": [], "price": [], "event_ts": [], "seq_num": [],
    }

    symbol_list = list(SYMBOLS.keys())
    seq_num = 1
    base_ts = datetime.now(timezone.utc).replace(tzinfo=None)

    for _ in range(num_trades):
        if fast_mode:
            symbol = random.choice(symbol_list)
            side = "BUY" if random.random() < 0.5 else "SELL"
            quantity = random.randrange(10, 501, 10)
            price = round(SYMBOLS[symbol] * random.uniform(0.99, 1.01), 2)
            order_id = f"ORD-{seq_num:08d}"
            exec_id = f"EXEC-{seq_num:08d}"
            int_row = (f"INT-{seq_num:08d}", order_id, exec_id, symbol, side, quantity, price, base_ts)
            exg_row = (f"EXG-{seq_num:08d}", order_id, exec_id, symbol, side, quantity, price, base_ts, seq_num)
        else:
            internal, exchange = create_trades(seq_num=seq_num)
            int_row = _to_internal_row(internal)
            exg_row = _to_exchange_row(exchange)
            symbol, quantity, price, exec_id = internal.symbol, internal.quantity, internal.price, internal.exec_id

        roll = random.random()
        threshold = 0.0

        # Step through rates with cumulative boundaries (max one fault per trade)
        if roll < (threshold := threshold + SYMBOL_MISMATCH_INTERNAL_RATE):
            wrong_symbol = random.choice([s for s in symbol_list if s != symbol])
            bad_int = (int_row[0], int_row[1], int_row[2], wrong_symbol, *int_row[4:])
            _append_internal(internal_cols, bad_int)
            _append_exchange(exchange_cols, exg_row)
            if log_faults:
                logging.info(f"SYMBOL_MISMATCH_INT | exec_id={exec_id} | {symbol} -> {wrong_symbol}")

        elif roll < (threshold := threshold + DUPLICATE_RATE):
            _append_internal(internal_cols, int_row)
            _append_exchange(exchange_cols, exg_row)
            seq_num += 1
            dup_id = f"EXG-{seq_num:08d}-D" if fast_mode else make_id("EXG", str(seq_num), "duplicate")
            dup_exg = (dup_id, *exg_row[1:8], seq_num)
            _append_exchange(exchange_cols, dup_exg)
            if log_faults:
                logging.info(f"DUPLICATE | exec_id={exec_id} | dup_seq_num={seq_num}")

        elif roll < (threshold := threshold + DROP_INTERNAL_RATE):
            _append_exchange(exchange_cols, exg_row)
            if log_faults:
                logging.info(f"DROP_INTERNAL | exec_id={exec_id} | seq_num={seq_num}")

        elif roll < (threshold := threshold + SYMBOL_MISMATCH_EXCHANGE_RATE):
            wrong_symbol = random.choice([s for s in symbol_list if s != symbol])
            bad_exg = (exg_row[0], exg_row[1], exg_row[2], wrong_symbol, *exg_row[4:])
            _append_internal(internal_cols, int_row)
            _append_exchange(exchange_cols, bad_exg)
            if log_faults:
                logging.info(f"SYMBOL_MISMATCH_EXG | exec_id={exec_id} | {symbol} -> {wrong_symbol}")

        elif roll < (threshold := threshold + DROP_EXCHANGE_RATE):
            _append_internal(internal_cols, int_row)
            if log_faults:
                logging.info(f"DROP_EXCHANGE | exec_id={exec_id} | skipped_seq_num={seq_num}")

        elif roll < (threshold := threshold + QTY_MISMATCH_RATE):
            bad_qty = max(1, quantity // 2)
            bad_exg = (*exg_row[:5], bad_qty, *exg_row[6:])
            _append_internal(internal_cols, int_row)
            _append_exchange(exchange_cols, bad_exg)
            if log_faults:
                logging.info(f"QTY_MISMATCH | exec_id={exec_id} | {quantity} -> {bad_qty}")

        elif roll < (threshold := threshold + PRICE_MISMATCH_RATE):
            bad_price = round(price + random.choice([-0.05, 0.05]), 2)
            bad_exg = (*exg_row[:6], bad_price, *exg_row[7:])
            _append_internal(internal_cols, int_row)
            _append_exchange(exchange_cols, bad_exg)
            if log_faults:
                logging.info(f"PRICE_MISMATCH | exec_id={exec_id} | {price} -> {bad_price}")

        else:
            _append_internal(internal_cols, int_row)
            _append_exchange(exchange_cols, exg_row)

        seq_num += 1

    _bulk_insert(con, internal_cols, exchange_cols)


def main() -> None:
    with duckdb.connect(DB_PATH) as con:
        init_db(con)
        generate_batch(con, num_trades=50, log_faults=True)

        print("Internal Counts:", con.execute("SELECT COUNT(*) FROM internal_trades").fetchall())
        print("External Counts:", con.execute("SELECT COUNT(*) FROM exchange_drop_copy").fetchall())

if __name__ == "__main__":
    main()