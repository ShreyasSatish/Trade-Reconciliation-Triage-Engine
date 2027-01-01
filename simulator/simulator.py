from datetime import datetime, timezone
from pathlib import Path
from hashlib import sha256
import sys
import duckdb
import random
import logging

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


def generate_batch(
    con: duckdb.DuckDBPyConnection,
    num_trades: int,
    log_faults: bool = False,
) -> None:
    internal_rows: list[tuple] = []
    exchange_rows: list[tuple] = []
    symbol_list = list(SYMBOLS.keys())
    seq_num = 1

    for _ in range(num_trades):
        internal, exchange = create_trades(seq_num=seq_num)

        roll = random.random()
        threshold = 0.0

        # Step through rates with cumulative boundaries (max one fault per trade)
        if roll < (threshold := threshold + SYMBOL_MISMATCH_INTERNAL_RATE):
            wrong_symbol = random.choice([s for s in symbol_list if s != internal.symbol])
            bad_internal = internal.model_copy(update={"symbol": wrong_symbol})
            internal_rows.append(_to_internal_row(bad_internal))
            exchange_rows.append(_to_exchange_row(exchange))

            if log_faults:
                logging.info(f"SYMBOL_MISMATCH_INT | exec_id={internal.exec_id} | {internal.symbol} -> {bad_internal.symbol}")

        elif roll < (threshold := threshold + DUPLICATE_RATE):
            internal_rows.append(_to_internal_row(internal))
            exchange_rows.append(_to_exchange_row(exchange))
            seq_num += 1
            dup_exchange = exchange.model_copy(
                update={
                    "event_id": make_id("EXG", str(seq_num), "duplicate"),
                    "seq_num": seq_num,
                }
            )
            exchange_rows.append(_to_exchange_row(dup_exchange))

            if log_faults:
                logging.info(f"DUPLICATE | exec_id={exchange.exec_id} | dup_seq_num={seq_num}")

        elif roll < (threshold := threshold + DROP_INTERNAL_RATE):
            exchange_rows.append(_to_exchange_row(exchange))

            if log_faults:
                logging.info(f"DROP_INTERNAL | exec_id={exchange.exec_id} | seq_num={seq_num}")

        elif roll < (threshold := threshold + SYMBOL_MISMATCH_EXCHANGE_RATE):
            wrong_symbol = random.choice([s for s in symbol_list if s != internal.symbol])
            bad_exchange = exchange.model_copy(update={"symbol": wrong_symbol})
            internal_rows.append(_to_internal_row(internal))
            exchange_rows.append(_to_exchange_row(bad_exchange))

            if log_faults:
                logging.info(f"SYMBOL_MISMATCH_EXG | exec_id={exchange.exec_id} | {exchange.symbol} -> {bad_exchange.symbol}")

        elif roll < (threshold := threshold + DROP_EXCHANGE_RATE):
            internal_rows.append(_to_internal_row(internal))

            if log_faults:
                logging.info(f"DROP_EXCHANGE | exec_id={internal.exec_id} | skipped_seq_num={seq_num}")

        elif roll < (threshold := threshold + QTY_MISMATCH_RATE):
            bad_qty = max(1, exchange.quantity // 2)
            bad_exchange = exchange.model_copy(update={"quantity": bad_qty})
            internal_rows.append(_to_internal_row(internal))
            exchange_rows.append(_to_exchange_row(bad_exchange))

            if log_faults:
                logging.info(f"QTY_MISMATCH | exec_id={exchange.exec_id} | {internal.quantity} -> {bad_qty}")

        elif roll < (threshold := threshold + PRICE_MISMATCH_RATE):
            bad_price = round(exchange.price + random.choice([-0.05, 0.05]), 2)
            bad_exchange = exchange.model_copy(update={"price": bad_price})
            internal_rows.append(_to_internal_row(internal))
            exchange_rows.append(_to_exchange_row(bad_exchange))

            if log_faults:
                logging.info(f"PRICE_MISMATCH | exec_id={exchange.exec_id} | {internal.price} -> {bad_price}")

        else:
            internal_rows.append(_to_internal_row(internal))
            exchange_rows.append(_to_exchange_row(exchange))

        seq_num += 1

    con.execute("BEGIN TRANSACTION")
    if internal_rows:
        con.executemany(
            """
            INSERT INTO internal_trades
            (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            internal_rows,
        )
    if exchange_rows:
        con.executemany(
            """
            INSERT INTO exchange_drop_copy
            (event_id, order_id, exec_id, symbol, side, quantity, price, event_ts, seq_num)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            exchange_rows,
        )
    con.execute("COMMIT")


def main() -> None:
    with duckdb.connect(DB_PATH) as con:
        init_db(con)
        generate_batch(con, num_trades=50, log_faults=True)

        print("Internal Counts:", con.execute("SELECT COUNT(*) FROM internal_trades").fetchall())
        print("External Counts:", con.execute("SELECT COUNT(*) FROM exchange_drop_copy").fetchall())

if __name__ == "__main__":
    main()