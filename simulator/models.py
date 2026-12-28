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