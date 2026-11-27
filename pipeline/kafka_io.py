"""Briques Kafka partagées : création des topics, producer fiable, consumer "batch".

Garanties retenues : **at-least-once** de bout en bout.
- Producer : `enable.idempotence=true`, `acks=all` -> pas de doublon créé par les
  reprises réseau du producer lui-même, aucun message perdu si le broker l'a acquitté.
- Consumer : `enable.auto.commit=false` ; l'offset n'est commité qu'APRÈS traitement et
  `flush()` des messages produits en aval. Un crash entre les deux -> les messages sont
  relus et retraités (doublons possibles en aval) -> absorbés par la clé `event_id`
  (déduplication + écriture idempotente dans le stockage).
"""
from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from pipeline.config import KAFKA, KafkaConfig
from pipeline.logging_utils import get_logger

log = get_logger(__name__)


def topic_specs(cfg: KafkaConfig = KAFKA) -> list[NewTopic]:
    seven_days = str(7 * 24 * 3600 * 1000)
    thirty_days = str(30 * 24 * 3600 * 1000)
    return [
        NewTopic(cfg.topic_raw, cfg.partitions_data, cfg.replication_factor,
                 config={"retention.ms": seven_days, "compression.type": "producer"}),
        NewTopic(cfg.topic_validated, cfg.partitions_data, cfg.replication_factor,
                 config={"retention.ms": seven_days, "compression.type": "producer"}),
        # DLQ : rétention plus longue, le temps d'analyser et de rejouer les rejets.
        NewTopic(cfg.topic_dlq, cfg.partitions_dlq, cfg.replication_factor,
                 config={"retention.ms": thirty_days}),
    ]


def ensure_topics(cfg: KafkaConfig = KAFKA) -> dict[str, str]:
    """Crée les topics manquants (idempotent). Retourne {topic: "created"|"exists"}."""
    admin = AdminClient({"bootstrap.servers": cfg.bootstrap_servers})
    existing = set(admin.list_topics(timeout=15).topics)
    status = {}
    to_create = [t for t in topic_specs(cfg) if t.topic not in existing]
    for t in topic_specs(cfg):
        status[t.topic] = "exists" if t.topic in existing else "created"
    if to_create:
        for topic, fut in admin.create_topics(to_create).items():
            try:
                fut.result()
            except KafkaException as exc:
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise
                status[topic] = "exists"
    log.info("topics_ensured", extra={"topics": status})
    return status


def make_producer(client_id: str, cfg: KafkaConfig = KAFKA) -> Producer:
    return Producer({
        "bootstrap.servers": cfg.bootstrap_servers,
        "client.id": client_id,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 20,
        "delivery.timeout.ms": 120000,
    })


class DeliveryTracker:
    """Compte les accusés de réception par topic/partition (vérification de la répartition)."""

    def __init__(self) -> None:
        self.delivered: Counter = Counter()
        self.failed: list[str] = []

    def callback(self, err, msg: Message) -> None:  # noqa: ANN001
        if err is not None:
            self.failed.append(str(err))
        else:
            self.delivered[f"{msg.topic()}[{msg.partition()}]"] += 1


def produce_json(
    producer: Producer, topic: str, key: str | None, value: dict[str, Any],
    headers: dict[str, str] | None = None, tracker: DeliveryTracker | None = None,
) -> None:
    while True:
        try:
            producer.produce(
                topic,
                key=key.encode() if key is not None else None,
                value=json.dumps(value, ensure_ascii=False).encode(),
                headers=[(k, v.encode()) for k, v in (headers or {}).items() if v is not None],
                on_delivery=tracker.callback if tracker else None,
            )
            break
        except BufferError:  # file d'attente locale pleine : on laisse partir des messages
            producer.poll(0.5)
    producer.poll(0)


def flush_or_raise(producer: Producer, tracker: DeliveryTracker, timeout: float = 60) -> None:
    remaining = producer.flush(timeout)
    if remaining or tracker.failed:
        raise KafkaException(
            f"{remaining} messages non acquittés, {len(tracker.failed)} échecs : {tracker.failed[:3]}"
        )


def _with_retry(fn, *args, attempts: int = 10, delay_s: float = 2.0, **kwargs):
    """Réessaie les erreurs Kafka *transitoires* (coordinateur en cours d'élection/chargement,
    fréquent juste après le démarrage du broker)."""
    for attempt in range(1, attempts + 1):
        try:
            return fn(*args, **kwargs)
        except KafkaException as exc:
            err = exc.args[0] if exc.args else None
            retriable = getattr(err, "retriable", lambda: False)() or any(
                code in str(exc) for code in ("NOT_COORDINATOR", "COORDINATOR_LOAD_IN_PROGRESS",
                                              "COORDINATOR_NOT_AVAILABLE"))
            if not retriable or attempt == attempts:
                raise
            log.warning("kafka_transient_error", extra={"attempt": attempt, "error": str(exc)})
            time.sleep(delay_s)


def headers_to_dict(msg: Message) -> dict[str, str]:
    return {k: (v.decode() if isinstance(v, bytes) else v) for k, v in (msg.headers() or [])}


def consume_until_end(
    topic: str,
    group_id: str,
    handler: Callable[[list[Message]], None],
    cfg: KafkaConfig = KAFKA,
    batch_size: int = 500,
    poll_timeout_s: float = 1.0,
    max_idle_polls: int = 15,
) -> dict[str, Any]:
    """Consomme `topic` depuis les offsets commités du groupe jusqu'à la fin *observée au
    démarrage* (high watermark), en appelant `handler(batch)` puis en commitant.

    Mode "batch" adapté à Airflow : la tâche se termine quand le retard est résorbé.
    Les partitions sont assignées explicitement (pas d'attente de rebalance), les offsets
    restent ceux du consumer group (reprise là où la dernière exécution s'est arrêtée).
    """
    consumer = Consumer({
        "bootstrap.servers": cfg.bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    try:
        meta = consumer.list_topics(topic, timeout=15)
        if meta.topics[topic].error is not None:
            raise KafkaException(meta.topics[topic].error)
        partitions = [TopicPartition(topic, p) for p in sorted(meta.topics[topic].partitions)]
        committed = _with_retry(consumer.committed, partitions, timeout=15)

        targets: dict[int, int] = {}
        start_positions: dict[int, int] = {}
        for tp in committed:
            low, high = consumer.get_watermark_offsets(tp, timeout=15)
            start = tp.offset if tp.offset >= 0 else low
            start_positions[tp.partition] = start
            if high > start:
                targets[tp.partition] = high
        lag_before = sum(targets[p] - start_positions[p] for p in targets)
        log.info("consume_start", extra={"topic": topic, "group": group_id,
                                         "lag_before": lag_before, "targets": targets})
        stats = {"topic": topic, "group": group_id, "lag_before": lag_before,
                 "consumed": 0, "per_partition": Counter()}
        if not targets:
            return stats

        consumer.assign([TopicPartition(topic, p, start_positions[p]) for p in targets])
        remaining = dict(targets)
        idle = 0
        while remaining:
            msgs = consumer.consume(num_messages=batch_size, timeout=poll_timeout_s)
            if not msgs:
                idle += 1
                if idle >= max_idle_polls:
                    raise TimeoutError(f"aucun message reçu alors que {remaining} restent à lire")
                continue
            idle = 0
            batch = []
            next_offsets: dict[int, int] = {}
            for m in msgs:
                if m.error():
                    raise KafkaException(m.error())
                # On ignore ce qui dépasse la cible (arrivé après le démarrage) :
                # ce sera lu par la prochaine exécution.
                if m.partition() in remaining:
                    batch.append(m)
                    next_offsets[m.partition()] = m.offset() + 1
                    if m.offset() + 1 >= remaining[m.partition()]:
                        del remaining[m.partition()]
            if batch:
                handler(batch)  # doit lever une exception en cas d'échec -> pas de commit
                # Commit explicite des offsets réellement traités (et pas de la position
                # interne du consumer, qui peut être en avance).
                _with_retry(
                    consumer.commit,
                    offsets=[TopicPartition(topic, p, o) for p, o in next_offsets.items()],
                    asynchronous=False,
                )
                stats["consumed"] += len(batch)
                stats["per_partition"].update(m.partition() for m in batch)
        stats["per_partition"] = dict(stats["per_partition"])
        log.info("consume_done", extra={k: v for k, v in stats.items()})
        return stats
    finally:
        consumer.close()


def consumer_lag(topic: str, group_id: str, cfg: KafkaConfig = KAFKA) -> int:
    consumer = Consumer({"bootstrap.servers": cfg.bootstrap_servers, "group.id": group_id,
                         "enable.auto.commit": False})
    try:
        meta = consumer.list_topics(topic, timeout=15)
        partitions = [TopicPartition(topic, p) for p in meta.topics[topic].partitions]
        lag = 0
        for tp in _with_retry(consumer.committed, partitions, timeout=15):
            low, high = consumer.get_watermark_offsets(tp, timeout=15)
            lag += high - (tp.offset if tp.offset >= 0 else low)
        return lag
    finally:
        consumer.close()


def partition_distribution(topic: str, cfg: KafkaConfig = KAFKA) -> dict[int, int]:
    """Nombre de messages présents par partition (high - low watermark)."""
    consumer = Consumer({"bootstrap.servers": cfg.bootstrap_servers, "group.id": "fuel-inspector"})
    try:
        meta = consumer.list_topics(topic, timeout=15)
        out = {}
        for p in sorted(meta.topics[topic].partitions):
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=15)
            out[p] = high - low
        return out
    finally:
        consumer.close()
