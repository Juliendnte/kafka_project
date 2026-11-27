"""Crée les topics du projet (idempotent) et affiche leur configuration.

    python kafka/scripts/create_topics.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka.admin import AdminClient  # noqa: E402

from pipeline.config import KAFKA  # noqa: E402
from pipeline.kafka_io import ensure_topics  # noqa: E402

if __name__ == "__main__":
    status = ensure_topics()
    meta = AdminClient({"bootstrap.servers": KAFKA.bootstrap_servers}).list_topics(timeout=10)
    for topic, state in status.items():
        print(f"{topic:<25} {state:<8} partitions={len(meta.topics[topic].partitions)}")
