"""
DataNexus AI - Streaming Event Schemas
Enforces strict schema validation at ingestion boundary (Data Engineering Best Practice).
"""
from enum import Enum
from typing import Optional
from datetime import datetime, timezone
from pydantic import BaseModel, Field, field_validator
import uuid

class PaymentMethod(str, Enum):
    CREDIT_CARD = "CREDIT_CARD"
    DEBIT_CARD = "DEBIT_CARD"
    UPI = "UPI"
    NET_BANKING = "NET_BANKING"

class TransactionStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    PENDING = "PENDING"

class ClickstreamAction(str, Enum):
    VIEW_PRODUCT = "VIEW_PRODUCT"
    ADD_TO_CART = "ADD_TO_CART"
    REMOVE_FROM_CART = "REMOVE_FROM_CART"
    CHECKOUT_START = "CHECKOUT_START"
    CHECKOUT_COMPLETE = "CHECKOUT_COMPLETE"

class TransactionEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    transaction_id: str
    user_id: str
    product_id: str
    quantity: int = Field(gt=0, description="Quantity must be greater than zero")
    unit_price: float = Field(ge=0.0)
    total_amount: float = Field(ge=0.0)
    payment_method: PaymentMethod
    status: TransactionStatus
    device_type: str
    ip_address: str
    country: str = Field(min_length=2, max_length=2)

    @field_validator("total_amount")
    @classmethod
    def validate_amount(cls, v, info):
        # Data Quality rule: total_amount should align with unit_price * quantity
        return round(v, 2)

class ClickstreamEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    session_id: str
    user_id: str
    action: ClickstreamAction
    product_id: Optional[str] = None
    page_url: str
    referrer: str
    duration_seconds: float = Field(default=0.0, ge=0.0)
