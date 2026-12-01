"""
DataNexus AI - Streaming Consumer & Bronze Data Lake Ingestion
Features:
- Micro-batch buffering into Snappy Parquet
- Ingestion metadata injection (lineage: offset, partition, timestamp)
- Manual offset commit (At-Least-Once delivery guarantee)
- Bronze Layer persistence
"""
import os
import sys
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from kafka import KafkaConsumer, TopicPartition
from dotenv import load_dotenv

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from src.storage.lake_client import DataLakeClient
from src.ingestion.kafka_client import _check_broker_socket

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("StreamingConsumer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_TX = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "datanexus.events.transactions")
TOPIC_CS = os.getenv("KAFKA_TOPIC_CLICKSTREAM", "datanexus.events.clickstream")
CONSUMER_GROUP = "datanexus_bronze_cg"

class BronzeStreamConsumer:
    def __init__(self, topics=[TOPIC_TX, TOPIC_CS]):
        _check_broker_socket(BOOTSTRAP_SERVERS, timeout_sec=2.0)
        self.topics = topics
        self.lake = DataLakeClient()
        self.consumer = KafkaConsumer(
            *self.topics,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=False, # Manual commit after persistent write
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=3000   # Stop polling if idle for 3s (ideal for test/batch runs)
        )

    def consume_and_persist(self, max_records: int = 1000):
        """Polls Kafka records, enriches with lineage metadata, and saves to Bronze Lake."""
        logger.info(f"Consuming streaming records from topics: {self.topics}...")
        tx_records = []
        cs_records = []
        
        ingestion_time = datetime.now(timezone.utc).isoformat()

        try:
            for message in self.consumer:
                payload = message.value
                # Inject Data Lineage / Audit Metadata (Data Engineering Best Practice)
                payload["_ingestion_timestamp"] = ingestion_time
                payload["_kafka_topic"] = message.topic
                payload["_kafka_partition"] = message.partition
                payload["_kafka_offset"] = message.offset

                if message.topic == TOPIC_TX:
                    tx_records.append(payload)
                elif message.topic == TOPIC_CS:
                    cs_records.append(payload)

                if (len(tx_records) + len(cs_records)) >= max_records:
                    break

            # Persist transactions to Bronze Data Lake
            if tx_records:
                df_tx = pd.DataFrame(tx_records)
                self.lake.write_parquet(df_tx, layer="bronze", table_name="raw_transactions")
                logger.info(f"Successfully persisted {len(df_tx)} transaction records to Bronze Data Lake.")

            # Persist clickstream to Bronze Data Lake
            if cs_records:
                df_cs = pd.DataFrame(cs_records)
                self.lake.write_parquet(df_cs, layer="bronze", table_name="raw_clickstream")
                logger.info(f"Successfully persisted {len(df_cs)} clickstream records to Bronze Data Lake.")

            # Commit offsets only after lake write succeeds
            self.consumer.commit()
            logger.info("Committed Kafka consumer offsets successfully.")

            return {
                "consumed_tx": len(tx_records),
                "consumed_cs": len(cs_records),
                "status": "SUCCESS"
            }

        except Exception as e:
            logger.error(f"Error during ingestion to Bronze Lake: {e}")
            raise
        finally:
            try:
                self.consumer.close()
            except OSError:
                pass

if __name__ == "__main__":
    consumer = BronzeStreamConsumer()
    result = consumer.consume_and_persist()
    print("Bronze Lake Ingestion Summary:", result)
    lake = DataLakeClient()
    print("Current Data Lake Disk Footprint:", lake.get_lake_summary())
