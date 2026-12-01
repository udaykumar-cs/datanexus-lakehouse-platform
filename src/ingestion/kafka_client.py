"""
DataNexus AI - Kafka Streaming Client (AWS MSK / Kinesis Equivalent)
Handles producer/consumer operations and broker health check.
"""
import os
import json
import socket
from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
from kafka.admin import NewTopic
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def _check_broker_socket(bootstrap_servers: str = BOOTSTRAP_SERVERS, timeout_sec: float = 1.5) -> bool:
    """Fast TCP reachability probe to avoid 30s kafka-python bootstrap hangs when broker is offline."""
    target = bootstrap_servers.split(",")[0].strip()
    host, _, port_str = target.partition(":")
    port = int(port_str) if port_str.isdigit() else 9092
    with socket.create_connection((host or "localhost", port), timeout=timeout_sec):
        return True

def get_admin_client(timeout_ms: int = 5000):
    return KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id='datanexus_admin',
        request_timeout_ms=timeout_ms,
        api_version=(3, 7),
    )

def ensure_topics_exist(topics):
    """Creates topics if they don't already exist with small retention limits."""
    admin = get_admin_client()
    try:
        existing_topics = admin.list_topics()
        new_topics = []
        for topic_name in topics:
            if topic_name not in existing_topics:
                new_topics.append(NewTopic(
                    name=topic_name,
                    num_partitions=1,
                    replication_factor=1,
                    topic_configs={
                        'retention.ms': '7200000', # 2 hours
                        'segment.bytes': '20971520' # 20MB
                    }
                ))
        if new_topics:
            admin.create_topics(new_topics=new_topics, validate_only=False)
            print(f"Created topics: {[t.name for t in new_topics]}")
        else:
            print("All required topics already exist.")
    finally:
        admin.close()

def get_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

def test_kafka_health():
    admin = None
    try:
        _check_broker_socket(BOOTSTRAP_SERVERS, timeout_sec=1.5)
        admin = get_admin_client(timeout_ms=2000)
        cluster_metadata = admin.describe_cluster()
        existing = admin.list_topics()
        return {
            "status": "HEALTHY",
            "cluster_id": cluster_metadata.get('cluster_id', 'local-kraft-1'),
            "topics": existing
        }
    except Exception as e:
        return {
            "status": "ERROR",
            "message": str(e)
        }
    finally:
        if admin is not None:
            try:
                admin.close()
            except Exception:
                pass

if __name__ == "__main__":
    health = test_kafka_health()
    print("Kafka Health Check:", health)
    if health["status"] == "HEALTHY":
        ensure_topics_exist([
            os.getenv("KAFKA_TOPIC_TRANSACTIONS", "datanexus.events.transactions"),
            os.getenv("KAFKA_TOPIC_CLICKSTREAM", "datanexus.events.clickstream")
        ])
