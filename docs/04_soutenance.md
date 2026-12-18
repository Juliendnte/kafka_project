# Trame de soutenance (environ 15 min)

## 1. Besoin métier et sources (2 min)
- Question : *où et quand faire le plein au meilleur prix dans le 13, et comment les prix évoluent-ils ?*
- Source : API open data du Ministère de l'Économie (OpenDataSoft), JSON, publique, mise à jour toutes les 10 min.
- Problème : l'API ne donne que le dernier prix, il faut un pipeline pour **historiser**.
- Voir [01_cadrage.md](01_cadrage.md) §1-3 (tableau des 3V).

## 2. Choix d'architecture (3 min)
- Pattern : micro-batch incrémental toutes les 30 min (source en pull, vélocité modérée) avec Kafka pour découpler.
- Schéma : [01_cadrage.md](01_cadrage.md) §5.
- Kafka : 3 topics (raw / validated / dlq), clé `station_id` pour l'ordre par station, 3 partitions.
- At-least-once + `event_id` + insertion idempotente = pas de doublon en base.

## 3. Fonctionnement du pipeline (3 min)
Montrer le DAG dans Airflow (vue Graph), puis un message brut et un message validé dans Kafka UI
(http://localhost:8082), avec leurs en-têtes `correlation_id`.

## 4. Démonstration (3 min)
```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion -c '{"lookback_hours": 3}'
.venv/bin/python kafka/scripts/check_distribution.py
.venv/bin/python -m pipeline.cli runs --last 3
.venv/bin/python -m pipeline.cli report --fuel E10
```

## 5. Scénario d'erreur (3 min)
1. `simulate_api_outage=true` : montrer les 4 `source_request_retry` dans le log de l'essai 1, puis la réussite à l'essai 2.
2. `inject_invalid_ratio=0.2` : DLQ dans Kafka UI, `pipeline.cli trace <correlation_id>`, alerte `dlq_rate`.
3. *Clear* d'un run : le nombre de lignes ne bouge pas.
4. `outage_all_tries=true` : 3 retries loggés sans bruit, puis **une** carte Teams `task_failed` ;
   run normal suivant : carte verte « Alerte résolue ». Montrer http://localhost:8099 et
   `pipeline.cli alerts` (envoyée / dédupliquée / résolue). Voir [05_alerting.md](05_alerting.md).

## 6. Limites et améliorations (1 min)

| Limite actuelle | Amélioration possible |
|---|---|
| Un seul broker Kafka, réplication 1 | 3 brokers, `replication.factor=3`, `min.insync.replicas=2` |
| SQLite comme stockage (un seul écrivain) | PostgreSQL/TimescaleDB ou un data lake Parquet partitionné par date |
| At-least-once + dédup en sortie | Transactions Kafka (exactly-once) entre `raw` et `validated` |
| Les messages sont passés entre tâches via Kafka, les métriques via XCom | Kafka Connect (sink JDBC) pour le chargement |
| Consumers « batch » lancés par Airflow | Consumer de validation en continu (service dédié) si le besoin devient temps réel |
| Alertes Teams avec seuils fixes, stockées dans SQLite | Prometheus + Grafana/Alertmanager, astreinte (PagerDuty), détection d'anomalies sur l'historique |
| Département 13 seulement (offset limité à 10 000) | Une requête par département en parallèle (dynamic task mapping) pour la France entière |
| Pas de rejeu automatique de la DLQ | DAG de *redrive* : relire la DLQ, re-valider avec le nouveau contrat, republier |
| Contrat JSON Schema dans un fichier | Schema Registry (Avro/JSON) avec règles de compatibilité |
| Airflow `standalone` + SQLite (SequentialExecutor) | Postgres + LocalExecutor/CeleryExecutor |
| Ruptures de stock et services non exploités | Topic `fuel.stations.status` pour les ruptures |
