from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
import duckdb
import random
import logging

from models import ExchangeDropCopy, InternalTrade

random.seed(42)

logging.basicConfig(
    filename="faults.log",
    filemode="w",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

# Set rates for faults occuring
PRICE_MISMATCH_RATE = 0.07  # Rounding/price discrepancy
QTY_MISMATCH_RATE = 0.06    # Wrong quantity
DROP_EXCHANGE_RATE = 0.05   # Orphaned order
SYMBOL_MISMATCH_EXCHANGE_RATE = 0.04 # Wrong ticker symbol in exchange
DROP_INTERNAL_RATE = 0.03   # Phantom fill
DUPLICATE_RATE = 0.02       # Duplicate execution
SYMBOL_MISMATCH_INTERNAL_RATE = 0.01 # Wrong ticker symbol internally


DB_PATH = "trades/trades.duckdb"
SCHEMA_PATH = Path("schema/trade_schema.sql")
SYMBOLS = {
    "AAPL": 225.0,
    "MSFT": 420.0,
    "NVDA": 125.0,
    "TSLA": 250.0,
    "AMZN": 200.0,
}


def init_db(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(SCHEMA_PATH.read_text())
    con.execute("DELETE FROM internal_trades")
    con.execute("DELETE FROM exchange_drop_copy")


def create_trades(seq_num: int) -> tuple[InternalTrade, ExchangeDropCopy]:
    order_id = f"ORD-{uuid4().hex[:8]}"
    exec_id = f"EXEC-{uuid4().hex[:8]}"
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

def main() -> None:
    with duckdb.connect(DB_PATH) as con:
        init_db(con)
        seq_num = 1

        for _ in range(1, 51):
            internal, exchange = create_trades(seq_num=seq_num)

            roll = random.random() # Number between 0 and 1
            threshold = 0.0

            # Step through rates and check against roll with cumulative boundaries
            # Only allow one error to occur per trade for now
            if roll < (threshold := threshold + SYMBOL_MISMATCH_INTERNAL_RATE):
                # Symbol mismatch (internal)
                wrong_symbol = random.choice([s for s in SYMBOLS if s != internal.symbol])
                bad_internal = internal.model_copy(update={"symbol": wrong_symbol})
                insert_trades(con, internal=bad_internal, exchange=exchange)

                # Log fault
                logging.info(f"SYMBOL_MISMATCH_INT | exec_id={internal.exec_id} | {internal.symbol} -> {bad_internal.symbol}")

            elif roll < (threshold := threshold + DUPLICATE_RATE):
                # Duplicate trade
                insert_trades(con, internal=internal, exchange=exchange)
                seq_num += 1
                dup_exchange = exchange.model_copy(
                    update={
                        "event_id": f"EXG-{uuid4().hex[:8]}",
                        "seq_num": seq_num
                    }
                )
                insert_trades(con, exchange=dup_exchange)

                # Log fault
                logging.info(f"DUPLICATE | exec_id={exchange.exec_id} | dup_seq_num={seq_num}")

            elif roll < (threshold := threshold + DROP_INTERNAL_RATE):
                # Drop internal trade
                insert_trades(con, exchange=exchange)

                # Log fault
                logging.info(f"DROP_INTERNAL | exec_id={exchange.exec_id} | seq_num={seq_num}")

            elif roll < (threshold := threshold + SYMBOL_MISMATCH_EXCHANGE_RATE):
                # Symbol mismatch (external)
                wrong_symbol = random.choice([s for s in SYMBOLS if s != internal.symbol])
                bad_exchange = exchange.model_copy(update={"symbol": wrong_symbol})
                insert_trades(con, internal=internal, exchange=bad_exchange)

                # Log fault
                logging.info(f"SYMBOL_MISMATCH_EXG | exec_id={exchange.exec_id} | {exchange.symbol} -> {bad_exchange.symbol}")

            elif roll < (threshold := threshold + DROP_EXCHANGE_RATE):
                # Drop exchange trade
                insert_trades(con, internal=internal)

                # Log fault
                logging.info(f"DROP_EXCHANGE | exec_id={internal.exec_id} | skipped_seq_num={seq_num}")

            elif roll < (threshold := threshold + QTY_MISMATCH_RATE):
                # Quantity mismatch
                bad_qty = max(1, exchange.quantity // 2)
                bad_exchange = exchange.model_copy(update={"quantity": bad_qty})
                insert_trades(con, internal=internal, exchange=bad_exchange)

                # Log fault
                logging.info(f"QTY_MISMATCH | exec_id{exchange.exec_id} | {internal.quantity} -> {bad_qty}")

            elif roll < (threshold := threshold + PRICE_MISMATCH_RATE):
                # Price mismatch
                bad_price = round(exchange.price + random.choice([-0.05, 0.05]), 2)
                bad_exchange = exchange.model_copy(update={"price": bad_price})
                insert_trades(con, internal=internal, exchange=bad_exchange)

                # Log fault
                logging.info(f"PRICE_MISMATCH | exec_id{exchange.exec_id} | {internal.price} -> {bad_price}")

            else:
                # Clean trade
                insert_trades(con, internal=internal, exchange=exchange)

            seq_num += 1


        # print("Internal:", con.execute("SELECT * FROM internal_trades").fetchall())
        # print("Exchange:", con.execute("SELECT * FROM exchange_drop_copy").fetchall())
        print("Interal Counts:", con.execute("SELECT COUNT(*) FROM internal_trades"))
        print("External Counts:", con.execute("SELECT COUNT(*) FROM exchange_drop_copy"))

if __name__ == "__main__":
    main()