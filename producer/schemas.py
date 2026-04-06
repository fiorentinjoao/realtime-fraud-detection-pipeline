from datetime import datetime
from enum import Enum
from pydantic import BaseModel, Field


class TransactionStatus(str, Enum):
    PENDING = "pending"
    APPROVED = "approved"
    DECLINED = "declined"


class Transaction(BaseModel):
    transaction_id: str = Field(..., description="Unique transaction identifier")
    user_id: str = Field(..., description="User who made the transaction")
    amount: float = Field(..., gt=0, description="Transaction amount in USD")
    currency: str = Field(default="USD")
    merchant_id: str
    merchant_name: str
    merchant_category: str
    country: str
    city: str
    card_last_four: str
    timestamp: datetime
    status: TransactionStatus = TransactionStatus.PENDING
    is_international: bool = False
    device_type: str = "mobile"
    ip_address: str

    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}
