CREATE TABLE IF NOT EXISTS internal_trades (
    event_id VARCHAR,
    order_id VARCHAR,
    exec_id VARCHAR,
    symbol VARCHAR,
    side VARCHAR, -- 'BUY' or 'SELL'
    quantity INT,
    price DOUBLE,
    event_ts TIMESTAMP
);

CREATE TABLE IF NOT EXISTS exchange_drop_copy (
    event_id VARCHAR,
    order_id VARCHAR,
    exec_id VARCHAR,
    symbol VARCHAR,
    side VARCHAR,
    quantity INT,
    price DOUBLE,
    event_ts TIMESTAMP,
    seq_num INT
);

-- Table of resolution engine logs
CREATE TABLE IF NOT EXISTS resolution_log (
    log_id VARCHAR,
    exec_id VARCHAR,
    break_type VARCHAR,
    action_token VARCHAR,
    note VARCHAR,
    resolved_ts TIMESTAMP
);

-- Table of corrections that would 'wait' for manual approval
CREATE TABLE IF NOT EXISTS manual_bookings (
    booking_id VARCHAR,
    order_id VARCHAR,
    exec_id VARCHAR,
    symbol VARCHAR,
    side VARCHAR,
    quantity INT,
    price DOUBLE,
    event_ts TIMESTAMP,
    status VARCHAR, -- 'PENDING_APPROVAL' or 'APPROVED'
    reason VARCHAR
)