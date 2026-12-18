# Pipeline d'ingestion : prix des carburants (API → Kafka → Airflow)

Projet du module *Collecte & ingestion de données* (M1, YNOV Aix).

Le pipeline collecte en continu les **prix des carburants** publiés par le Ministère de l'Économie
(API open data OpenDataSoft) et les transporte dans **Kafka**. Il les **valide** (JSON Schema),
les **normalise**, les **déduplique** et les historise dans SQLite. Les rejets partent dans une **DLQ**.
L'ensemble est orchestré par **Airflow** et observable (logs JSON, métriques, `correlation_id`),
avec des **alertes sur Microsoft Teams** (déduplication, rappels, résolution, DAG de monitoring).

> **Question métier** : pour un carburant donné, quelles sont les stations les moins chères des
> Bouches-du-Rhône et comment leurs prix évoluent-ils dans le temps ?

| Document | Contenu |
|---|---|
| [docs/01_cadrage.md](docs/01_cadrage.md) | Étape 1 : contexte, source, 3V, choix du pattern, **schéma d'architecture** |
| [docs/02_choix_techniques.md](docs/02_choix_techniques.md) | Étapes 2 à 6 : connecteur, topics/partitions/clés, reprise et doublons, DAG, contrat de données, DLQ, observabilité |
| [docs/03_tests_et_resultats.md](docs/03_tests_et_resultats.md) | Étape 7 : exécution de bout en bout, scénarios d'erreur, vérifications |
| [docs/04_soutenance.md](docs/04_soutenance.md) | Trame de soutenance, limites et améliorations |
| [docs/05_alerting.md](docs/05_alerting.md) | Alerting Teams : SLO et seuils mesurés, anti-fatigue, branchement d'un vrai canal, tests |

## Architecture en bref

```
API OpenDataSoft ──(connecteur : reprises, pagination, where incrémental)──▶ fuel.prices.raw (3 part., clé station_id)
                                                                               │
                                   validate_and_route (normalise, JSON Schema, dédup)
                                         │                                     │
                     fuel.prices.validated (3 part., clé station_id)   fuel.prices.dlq (1 part.)
                                         │                                     │
                                  load_to_storage ── INSERT OR IGNORE ──▶ SQLite data/output/fuel_prices.db
                                                                               │
                                        monitor (volumes, rejets, fraîcheur, lag) ──▶ alertes + pipeline_runs
                                                                               │
          DAG pipeline_monitoring (fraîcheur, lag, DLQ 1 h, pipeline arrêté) ──▶ Notifier ──▶ Microsoft Teams
```

## Structure du projet

```
kafka-airflow/
├── airflow/dags/
│   ├── fuel_prices_dag.py            # DAG : dépendances, planification, retries, paramètres de démo
│   ├── pipeline_monitoring_dag.py    # DAG de monitoring : surveille l'ingestion, alerte sur Teams
│   └── utils/alerte.py               # callbacks Airflow partagés (échec définitif, retry, résolution)
├── connectors/
│   ├── http_client.py                # client REST générique : auth, timeouts, reprises + backoff
│   ├── opendatasoft.py               # pagination OpenDataSoft (réutilisable pour tout dataset ODS)
│   ├── fuel_prices.py                # extraction incrémentale + messages structurés
│   └── fault_injection.py            # pannes simulées (503, données corrompues)
├── validation/
│   ├── schemas/price_observation.schema.json   # contrat de données (JSON Schema 2020-12)
│   ├── normalize.py                  # normalisation + event_id (dédup)
│   └── validator.py                  # validation schéma + règles métier
├── pipeline/
│   ├── config.py                     # configuration (variables d'environnement)
│   ├── logging_utils.py              # logs structurés JSON
│   ├── alert_rules.py                # règles d'alerte : SLO, seuils warning/critical, runbooks
│   ├── notifier.py                   # dédup, cooldown, résolution, canaux Teams / Slack / email
│   ├── kafka_io.py                   # topics, producer idempotent, consumer batch, lag
│   ├── storage.py                    # SQLite idempotent (observations, rejets, runs)
│   ├── steps.py                      # étapes du pipeline (indépendantes d'Airflow)
│   └── cli.py                        # run / trace / report / runs / alerts / alert-test / health
├── monitoring/teams_webhook_mock.py  # faux Teams local pour la démo
├── kafka/scripts/                    # create_topics, producer, consumer, check_distribution
├── tests/                            # pytest (33 tests) + fixture API réelle
├── data/input/                       # zone d'atterrissage brute (JSONL par run), hors Git
├── data/output/                      # SQLite + métriques JSON, hors Git
├── docs/
├── docker-compose.yml                # Kafka (KRaft) + init des topics + Kafka UI + Airflow
├── requirements.txt / requirements-dev.txt / pyproject.toml
└── .env.example
```

Les données (`data/input`, `data/output`) et les logs sont **exclus du dépôt** (`.gitignore`) :
ils sont volumineux, régénérables et sans valeur dans le code source.

## Installation

Prérequis : Docker Desktop (Compose v2.24 ou plus récent), Python 3.10 ou plus récent (pour les scripts et tests sur la machine hôte), environ 4 Go de RAM libre.

```bash
cd kafka-airflow
cp .env.example .env              # facultatif : les valeurs par défaut fonctionnent
docker compose up -d              # Kafka, création des topics, Kafka UI, Airflow
```

Le premier démarrage d'Airflow prend 1 à 2 minutes (installation de `confluent-kafka` et `jsonschema`).
Pour suivre l'état des services :

```bash
docker compose ps
```

| Service | URL / accès |
|---|---|
| Airflow | http://localhost:8090 (admin / admin, **local uniquement**) |
| Kafka UI | http://localhost:8082 |
| Faux Teams (alertes reçues) | http://localhost:8099 |
| Kafka depuis la machine hôte | `localhost:9094` (dans Docker : `kafka:29092`) |

Les ports ont été choisis pour ne pas entrer en conflit avec une autre stack Kafka/Airflow (9092/8080/8081).

Environnement Python local (scripts, CLI, tests) :

```bash
python3 -m venv .venv
```

```bash
.venv/bin/pip install -r requirements-dev.txt
```

(ou `uv venv && uv pip install -r requirements-dev.txt`)

## Configuration

Tout se règle par variables d'environnement (`.env`, voir `.env.example`) :

| Variable | Défaut | Rôle |
|---|---|---|
| `FUEL_DEPARTMENTS` | `13` | Départements collectés, séparés par des virgules (ex. `13,84,83`) |
| `FUEL_API_KEY` | vide | Clé OpenDataSoft optionnelle (quotas plus élevés). Ne jamais la committer |
| `FUEL_API_PAGE_SIZE` | `100` | Taille de page (100 maximum) |
| `FUEL_API_MAX_RETRIES` / `FUEL_API_BACKOFF_BASE_S` / `FUEL_API_TIMEOUT_S` | `4` / `1` / `20` | Politique de reprise du connecteur |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | Broker vu de l'hôte (forcé à `kafka:29092` dans Airflow) |
| `TOPIC_DATA_PARTITIONS` / `TOPIC_DLQ_PARTITIONS` | `3` / `1` | Partitions (si les topics sont créés par le pipeline) |
| `ALERT_TEAMS_WEBHOOK_URL` | vide (faux Teams local) | URL du webhook Teams (Workflows). **Secret** : uniquement dans `.env` |
| `ALERT_COOLDOWN_MIN` / `ALERTS_SILENCED_UNTIL` | `60` / vide | Rappel d'une alerte active, silence de maintenance |
| `ALERT_*` (seuils) | voir `.env.example` | Seuils d'alerte (taux DLQ, fraîcheur, volume, lag, latence, durée, pipeline arrêté) |

Après une modification du `.env`, relancer la stack :

```bash
docker compose up -d --force-recreate airflow
```

## Utilisation

### Avec Airflow (mode normal)
Le DAG `fuel_prices_ingestion` est actif au démarrage et s'exécute **toutes les 30 minutes**.
Dans l'interface : *DAGs → fuel_prices_ingestion → Graph* pour voir les tâches et leurs logs.

Premier chargement plus large (48 h d'historique de mises à jour) :
```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion -c '{"lookback_hours": 48}'
```

Paramètres disponibles (*Trigger DAG w/ config*) :

| Paramètre | Défaut | Effet |
|---|---|---|
| `lookback_hours` | `1` | Chevauchement de la fenêtre d'extraction |
| `simulate_api_outage` | `false` | L'API répond 503 au 1er essai (démo des reprises) |
| `inject_invalid_ratio` | `0` | Part des stations corrompues + 1 message illisible (démo DLQ) |

### Sans Airflow (CLI, debug)
```bash
.venv/bin/python -m pipeline.cli run --lookback-hours 6
```
Mettre le DAG en pause avant : la CLI utilise les mêmes consumer groups.
```bash
docker exec fuel-airflow airflow dags pause fuel_prices_ingestion
```

### Consulter les résultats
```bash
.venv/bin/python -m pipeline.cli runs --last 5
```
```bash
.venv/bin/python -m pipeline.cli report --fuel GAZOLE --top 10
```
```bash
.venv/bin/python -m pipeline.cli trace <correlation_id>
```
```bash
sqlite3 data/output/fuel_prices.db "SELECT stage, error_type, errors FROM rejected_messages LIMIT 5"
```
- `runs` : historique, volumes et alertes ;
- `report` : réponse à la question métier ;
- `trace` : parcours d'un message ;
- la requête SQL : rejets archivés.

Tables SQLite : `price_observations` (historique des prix), `v_latest_prices` (dernier prix par
station et carburant), `rejected_messages` (DLQ archivée), `pipeline_runs` (métriques et alertes).

### Alertes Teams
Les alertes arrivent sur le canal Teams configuré (`ALERT_TEAMS_WEBHOOK_URL`) ou, par défaut,
sur le faux Teams local http://localhost:8099. Le DAG `pipeline_monitoring` tourne tous les quarts d'heure.
```bash
docker exec -w /opt/airflow/project fuel-airflow python -m pipeline.cli alert-test
```
```bash
.venv/bin/python -m pipeline.cli alerts
```
Brancher un vrai canal Teams et détail des règles : [docs/05_alerting.md](docs/05_alerting.md).

### Outils Kafka
```bash
.venv/bin/python kafka/scripts/check_distribution.py
```
```bash
.venv/bin/python kafka/scripts/consumer.py fuel.prices.dlq --max 3 --full
```
```bash
.venv/bin/python kafka/scripts/producer.py --from-file data/input/<date>/raw_<run>.jsonl
```
```bash
docker exec fuel-kafka kafka-consumer-groups --bootstrap-server localhost:29092 --describe --all-groups
```
- `check_distribution.py` : messages par partition et lag de chaque groupe ;
- `consumer.py` : inspection d'un topic, sans commit ;
- `producer.py --from-file` : rejeu d'un fichier d'atterrissage ;
- `kafka-consumer-groups` : offsets des groupes.

## Tests

Tests unitaires (sans Docker) :
```bash
.venv/bin/python -m pytest -q
```

Scénarios d'erreur de bout en bout (stack démarrée), détaillés dans [docs/03_tests_et_resultats.md](docs/03_tests_et_resultats.md) :

1. API indisponible :
```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion -c '{"simulate_api_outage": true, "lookback_hours": 2}'
```

2. Données invalides :
```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion -c '{"inject_invalid_ratio": 0.2, "lookback_hours": 3}'
```

3. Échec définitif d'une tâche, puis alerte Teams (~5 min avec les retries) :
```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion -c '{"outage_all_tries": true, "lookback_hours": 2}'
```

4. Idempotence (relancer un run existant ; remplacer la date par celle d'un run réel) :
```bash
docker exec fuel-airflow airflow tasks clear fuel_prices_ingestion -s 2026-11-27T12:00:00 -e 2026-11-27T12:00:00 -y
```

## Arrêt et nettoyage

Arrêter la stack :
```bash
docker compose down
```

Supprimer aussi les topics et la base Airflow (volumes Docker) :
```bash
docker compose down -v
```

Les données produites restent dans `data/`. Supprimer les sous-dossiers de `data/input/` et `data/output/` pour repartir de zéro.
