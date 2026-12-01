"""
DataNexus AI - Synthetic Enterprise Event Generator
Simulates realistic e-commerce traffic, user journeys, and controlled anomaly patterns.
"""
import random
import uuid
import sys
import os
from datetime import datetime, timezone
from pathlib import Path

# Add project root to path
sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from src.ingestion.event_schemas import (
    TransactionEvent, ClickstreamEvent,
    PaymentMethod, TransactionStatus, ClickstreamAction
)

USERS = [f"USR_{1000 + i}" for i in range(1, 25)]
PRODUCTS = [
    {"id": "PROD_001", "name": "Cloud Native Analytics Book", "price": 49.99},
    {"id": "PROD_002", "name": "Enterprise Data Pipeline Hub", "price": 499.00},
    {"id": "PROD_003", "name": "Wireless Sensor Node", "price": 89.50},
    {"id": "PROD_004", "name": "Machine Learning Accelerator Kit", "price": 299.99},
    {"id": "PROD_005", "name": "Developer Mechanical Keyboard", "price": 129.00},
]
DEVICES = ["MOBILE", "DESKTOP", "TABLET"]
COUNTRIES = ["IN", "US", "UK", "DE", "SG"]
REFERRERS = ["DIRECT", "GOOGLE_SEARCH", "LINKEDIN", "NEWSLETTER"]

def generate_transaction_event(inject_anomaly: bool = False) -> TransactionEvent:
    user = random.choice(USERS)
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 4)
    price = product["price"]
    
    if inject_anomaly:
        # Anomaly scenario: Extreme quantity spike or abnormal high value
        quantity = random.randint(50, 200)
        total_amount = round(quantity * price, 2)
        ip = "198.51.100.99" # Reserved test IP often flagged
    else:
        total_amount = round(quantity * price, 2)
        ip = f"192.168.1.{random.randint(2, 254)}"

    # 90% Success, 7% Failed, 3% Pending
    status_choice = random.choices(
        [TransactionStatus.SUCCESS, TransactionStatus.FAILED, TransactionStatus.PENDING],
        weights=[90, 7, 3]
    )[0]

    return TransactionEvent(
        transaction_id=f"TX_{uuid.uuid4().hex[:12].upper()}",
        user_id=user,
        product_id=product["id"],
        quantity=quantity,
        unit_price=price,
        total_amount=total_amount,
        payment_method=random.choice(list(PaymentMethod)),
        status=status_choice,
        device_type=random.choice(DEVICES),
        ip_address=ip,
        country=random.choice(COUNTRIES)
    )

def generate_clickstream_event(user_id: str = None) -> ClickstreamEvent:
    user = user_id or random.choice(USERS)
    product = random.choice(PRODUCTS)
    action = random.choice(list(ClickstreamAction))
    
    return ClickstreamEvent(
        session_id=f"SESS_{uuid.uuid4().hex[:10].upper()}",
        user_id=user,
        action=action,
        product_id=product["id"] if action != ClickstreamAction.CHECKOUT_COMPLETE else None,
        page_url=f"/products/{product['id']}" if action != ClickstreamAction.CHECKOUT_COMPLETE else "/checkout/summary",
        referrer=random.choice(REFERRERS),
        duration_seconds=round(random.uniform(2.5, 120.0), 2)
    )

if __name__ == "__main__":
    tx = generate_transaction_event()
    cs = generate_clickstream_event()
    print("Sample Normal Transaction:", tx.model_dump_json(indent=2))
    print("Sample Clickstream:", cs.model_dump_json(indent=2))
