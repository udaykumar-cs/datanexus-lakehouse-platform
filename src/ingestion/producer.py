"""
DataNexus AI - Enterprise Kafka Event Producer
Features:
- Partition key assignment (user_id) for ordered delivery
- Dead-Letter Queue (DLQ) for corrupt/malformed payloads
- Batching & delivery callbacks
- Anomaly injection flag for testing downstream ML detection
"""
import os
import sys
import json
import time
import logging
from pathlib import Path
from kafka import KafkaProducer
from dotenv import load_dotenv

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from src.ingestion.event_generator import generate_transaction_event, generate_clickstream_event
from src.ingestion.event_schemas import TransactionEvent, ClickstreamEvent
from src.ingestion.kafka_client import _check_broker_socket

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("KafkaProducer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_TX = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "datanexus.events.transactions")
TOPIC_CS = os.getenv("KAFKA_TOPIC_CLICKSTREAM", "datanexus.events.clickstream")
TOPIC_DLQ = "datanexus.events.dlq"

class DataNexusProducer:
    def __init__(self, bootstrap_servers: str = BOOTSTRAP_SERVERS):
        _check_broker_socket(bootstrap_servers, timeout_sec=2.0)
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",            # Highest durability guarantee
            retries=3,
            linger_ms=10,          # 10ms micro-batching for throughput
            batch_size=16384,      # 16KB batch
            request_timeout_ms=5000,
            max_block_ms=5000,
        )
        self.metrics = {"sent_tx": 0, "sent_cs": 0, "dlq_routed": 0, "errors": 0}

    def _on_send_success(self, record_metadata):
        logger.debug(f"Event delivered to {record_metadata.topic} [P:{record_metadata.partition} O:{record_metadata.offset}]")

    def _on_send_error(self, exc, payload):
        logger.error(f"Failed to deliver event: {exc}. Routing to DLQ.")
        self.metrics["errors"] += 1
        try:
            self.producer.send(TOPIC_DLQ, key="DLQ_ERROR", value={"error": str(exc), "payload": payload})
            self.metrics["dlq_routed"] += 1
        except Exception as dlq_err:
            logger.critical(f"DLQ fallback failed: {dlq_err}")

    def send_transaction(self, tx_event: TransactionEvent):
        """Sends a transaction event partitioned by user_id."""
        payload = tx_event.model_dump()
        future = self.producer.send(
            TOPIC_TX,
            key=tx_event.user_id, # Partition key ensures per-user ordering
            value=payload
        )
        future.add_callback(self._on_send_success)
        future.add_errback(lambda exc: self._on_send_error(exc, payload))
        self.metrics["sent_tx"] += 1

    def send_clickstream(self, cs_event: ClickstreamEvent):
        """Sends clickstream event partitioned by user_id."""
        payload = cs_event.model_dump()
        future = self.producer.send(
            TOPIC_CS,
            key=cs_event.user_id,
            value=payload
        )
        future.add_callback(self._on_send_success)
        future.add_errback(lambda exc: self._on_send_error(exc, payload))
        self.metrics["sent_cs"] += 1

    def produce_batch(self, count: int = 50, anomaly_ratio: float = 0.08):
        """Produces a defined batch of realistic events with controlled anomaly rates."""
        clamped_ratio = min(max(float(anomaly_ratio), 0.0), 1.0)
        anomaly_step = max(1, int(1 / clamped_ratio)) if clamped_ratio > 0 else 0
        logger.info(f"Producing batch of {count} transactions + clickstream events...")
        for i in range(count):
            is_anomaly = (i % anomaly_step == 0) if anomaly_step > 0 else False
            tx = generate_transaction_event(inject_anomaly=is_anomaly)
            cs = generate_clickstream_event(user_id=tx.user_id)
            
            self.send_transaction(tx)
            self.send_clickstream(cs)
        
        self.producer.flush()
        logger.info(f"Batch completed: {self.metrics}")
        return self.metrics

    def close(self):
        try:
            self.producer.flush()
            self.producer.close()
        except OSError:
            pass

if __name__ == "__main__":
    producer = DataNexusProducer()
    # Produce a sample batch of 60 events with 10% anomalies
    stats = producer.produce_batch(count=60, anomaly_ratio=0.10)
    producer.close()
    print("Producer execution finished successfully:", stats)
