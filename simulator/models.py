from datetime import datetime
from typing import Literal
from pydantic import BaseModel, Field


class InternalTrade(BaseModel):
    event_id: str
    order_id: str
    exec_id: str
    symbol: str
    side: Literal["BUY", "SELL"]
    quantity: int = Field(gt=0)
    price: float = Field(gt=0)
    event_ts: datetime


class ExchangeDropCopy(InternalTrade):
    seq_num: int = Field(ge=0)


class ResolutionLog(BaseModel):
    log_id: str
    exec_id: str
    break_type: Literal[
        "ORPHAN_ORDER",
        "PHANTOM_FILL",
        "SYMBOL_MISMATCH",
        "QTY_MISMATCH",
        "PRICE_MISMATCH",
        "DUPLICATE",
        "SEQ_GAP",
    ]
    action_taken: str
    note: str
    resolved_ts: datetime


class ManualBooking(BaseModel):
    booking_id: str
    order_id: str
    exec_id: str
    symbol: str
    side: Literal["BUY", "SELL"]
    quantity: int = Field(gt=0)
    price: float = Field(gt=0)
    event_ts: datetime
    status: Literal["PENDING_APPROVAL", "APPROVED"]
    reason: str