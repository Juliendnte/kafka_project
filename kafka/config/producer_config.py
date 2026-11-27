"""Configuration Kafka centralisée.

KAFKA_BOOTSTRAP_SERVERS :
  - localhost:9092 depuis ta machine (défaut)
  - kafka:29092 depuis un conteneur Docker (défini dans docker-compose pour Airflow)
"""
import os

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "commandes")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "ingestion-groupe")

PRODUCER_CONFIG = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "linger.ms": 5,
    "batch.size": 16384,
}

CONSUMER_CONFIG = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}
