"""Vérifie la publication / consommation / répartition des messages sur les topics.

Pour chaque topic : nombre de messages par partition et lag de chaque consumer group.

    python kafka/scripts/check_distribution.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pipeline.config import KAFKA  # noqa: E402
from pipeline.kafka_io import consumer_lag, partition_distribution  # noqa: E402

GROUPS = {
    KAFKA.topic_raw: KAFKA.group_validator,
    KAFKA.topic_validated: KAFKA.group_loader,
    KAFKA.topic_dlq: KAFKA.group_dlq_archiver,
}

if __name__ == "__main__":
    for topic, group in GROUPS.items():
        dist = partition_distribution(topic)
        total = sum(dist.values()) or 1
        print(f"\n{topic}  (consumer group {group}, lag = {consumer_lag(topic, group)})")
        for p, n in dist.items():
            bar = "#" * int(40 * n / total)
            print(f"  partition {p}: {n:>7} msg  {100 * n / total:5.1f}%  {bar}")
