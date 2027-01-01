from pathlib import Path


DB_PATH = "trades/trades.duckdb"
SCHEMA_PATH = Path("schema/trade_schema.sql")
SYMBOLS = {
    "AAPL": 225.0,
    "MSFT": 420.0,
    "NVDA": 125.0,
    "TSLA": 250.0,
    "AMZN": 200.0,
}

# Set rates for faults occurring
PRICE_MISMATCH_RATE = 0.07  # Rounding/price discrepancy
QTY_MISMATCH_RATE = 0.06  # Wrong quantity
DROP_EXCHANGE_RATE = 0.05  # Orphaned order
SYMBOL_MISMATCH_EXCHANGE_RATE = 0.04  # Wrong ticker symbol in exchange
DROP_INTERNAL_RATE = 0.03  # Phantom fill
DUPLICATE_RATE = 0.02  # Duplicate execution
SYMBOL_MISMATCH_INTERNAL_RATE = 0.01  # Wrong ticker symbol internally
