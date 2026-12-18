# Étapes 2 à 6 : choix techniques et justifications

## Étape 2 : le connecteur (`connectors/`)

Le connecteur est découpé en trois couches, de la plus générique à la plus spécifique :

| Module | Rôle | Réutilisable pour |
|---|---|---|
| `http_client.py` : `RestApiClient` | Session HTTP, authentification par en-tête, timeouts, **reprises** | N'importe quelle API REST JSON |
| `opendatasoft.py` : `OpenDataSoftConnector` | **Pagination** offset/limit triée (`order_by=id`), contrôle de la limite des 10 000 | Tout portail OpenDataSoft (data.economie.gouv.fr, opendata.paris.fr, ...) |
| `fuel_prices.py` : `FuelPricesConnector` | Clause `where` **incrémentale** sur la fenêtre, transformation en **messages structurés** | Ce jeu de données |

**Paramètres de connexion** : tous dans l'environnement (`.env`, voir `.env.example`) et lus par
`pipeline/config.py`. URL, dataset, départements, taille de page, timeout, nombre de reprises,
backoff. Le secret éventuel (`FUEL_API_KEY`) n'est jamais loggé ni committé (`.env` est dans `.gitignore`).

**Gestion des erreurs** :

| Erreur | Traitement |
|---|---|
| Timeout, connexion refusée, HTTP 429, 500, 502, 503, 504 | Reprise avec **backoff exponentiel + jitter** (1 s, 2 s, 4 s, 8 s...), en respectant `Retry-After` |
| Corps de réponse non JSON | Reprise (proxy ou page d'erreur transitoire) |
| HTTP 4xx (hors 429) | **Pas de reprise** : `SourceRequestError` (requête invalide, il faut corriger le code) |
| Reprises épuisées | `SourceUnavailableError`, puis **retry de la tâche Airflow** (30 s, 60 s, 120 s... jusqu'à 10 min) |
| Plus de 10 000 résultats | Erreur explicite : réduire le périmètre |

On a donc deux niveaux de reprise : courte (secondes, dans le connecteur) pour les
micro-coupures, longue (minutes, dans Airflow) pour les vraies pannes.

**Message structuré produit** (topic `fuel.prices.raw`) :
```json
{
  "schema_version": 1,
  "source": "data.economie.gouv.fr/prix-des-carburants-en-france-flux-instantane-v2",
  "correlation_id": "56c721b1-c7fa-47b0-af5b-7013ea1c9bb5",
  "run_id": "scheduled__2026-11-27T12:00:00+00:00",
  "extracted_at": "2026-11-27T12:51:12Z",
  "window": {"start": "2026-11-27T11:00:00Z", "end": "2026-11-27T12:30:00Z"},
  "station_id": 13380002,
  "payload": { "...": "enregistrement source intact" }
}
```
On garde le payload brut intact (pas de perte, rejouable). Le connecteur écrit aussi une copie
dans `data/input/<date>/raw_<run_id>.jsonl` (zone d'atterrissage), rejouable sans l'API :
`python kafka/scripts/producer.py --from-file ...`.

## Étape 3 : Kafka

### Topics

| Topic | Contenu | Partitions | Clé | Rétention |
|---|---|---|---|---|
| `fuel.prices.raw` | 1 message = 1 station extraite (payload brut) | 3 | `station_id` | 7 j |
| `fuel.prices.validated` | 1 message = 1 prix (station × carburant) validé et normalisé | 3 | `station_id` | 7 j |
| `fuel.prices.dlq` | Messages rejetés + métadonnées d'erreur | 1 | `station_id` d'origine | 30 j |

**Pourquoi séparer brut / validé** : le topic brut permet de **rejouer** la validation (par exemple après
correction du contrat) sans rappeler l'API. Le topic validé sert de contrat stable pour tous
les consommateurs en aval.

**Clé = `station_id`** : Kafka garantit l'ordre *au sein d'une partition*. Tous les messages
d'une même station vont dans la même partition, donc ses changements de prix sont lus dans
l'ordre. Avec ~274 stations (9 827 en France), la clé a une forte cardinalité et répartit
bien la charge. Mesure réelle : **35,6 % / 27,8 % / 36,6 %** sur `raw`.

**Pourquoi 3 partitions** : le volume est faible (moins de 1 000 messages par exécution), une partition
suffirait pour le débit. Trois partitions permettent :
- jusqu'à 3 consommateurs en parallèle dans un groupe si on étend à la France entière ;
- de démontrer et vérifier la répartition par clé ;
- de rester raisonnable sur un broker unique (chaque partition coûte des fichiers et de la mémoire).

Augmenter le nombre de partitions plus tard changerait la répartition des clés (hash modulo N)
et donc l'ordre pendant la transition : on dimensionne dès le départ avec un peu de marge.

**DLQ à 1 partition** : volume très faible, ordre sans importance, lecture humaine ou par un
script d'analyse. **Rétention de 30 jours** pour laisser le temps d'analyser et de rejouer.

**Réplication = 1** : un seul broker en local. En production, on utiliserait 3 réplicas avec `min.insync.replicas=2`.

### Producer et consumer

- **Producer** (`pipeline/kafka_io.py` : `make_producer`) : `enable.idempotence=true`, `acks=all`,
  compression `lz4`. Les en-têtes portent `correlation_id`, `run_id`, `event_id`. Un callback
  de livraison compte les acquittements par partition ; `flush_or_raise` fait échouer la tâche
  si un message n'est pas acquitté.
- **Consumer** (`consume_until_end`) : consumer « batch » adapté à Airflow. Il lit depuis les offsets
  commités du groupe jusqu'au high watermark *observé au démarrage*, puis s'arrête.
  `enable.auto.commit=false` : on commite **explicitement les offsets traités, après** le
  traitement et le `flush` des messages produits en aval.
- **Scripts autonomes** (`kafka/scripts/`) : `create_topics.py`, `producer.py` (depuis l'API ou
  un fichier), `consumer.py` (inspection sans commit) et `check_distribution.py` (répartition par
  partition et lag des groupes).

### Stratégie de reprise et risque de doublons

Garantie retenue : **at-least-once** de bout en bout, avec une **sortie idempotente**, ce qui donne un
résultat *effectivement exactly-once* dans la base.

| Scénario | Effet | Protection |
|---|---|---|
| Retry réseau du producer | Le message pourrait être écrit deux fois | `enable.idempotence=true` (le broker déduplique) |
| La tâche `extract` échoue après avoir publié une partie des messages, puis Airflow la relance | Stations republiées dans `raw` (nouveaux `correlation_id`) | `event_id` = sha256(station, carburant, date maj, prix) : même valeur, dédupliquée |
| Crash du validateur après avoir produit, mais avant le commit | Messages bruts relus, doublons dans `validated` | Dédup intra-exécution + `INSERT OR IGNORE` sur `event_id` |
| Crash du loader avant le commit | Messages validés relus | `INSERT OR IGNORE` : 0 ligne ajoutée |
| Relance manuelle d'un run Airflow (*clear*) | Même fenêtre ré-extraite | Fenêtre déterministe + `event_id`. **Testé : 702 lignes avant, 702 après** |
| Chevauchement volontaire des fenêtres (`lookback_hours`) | Mêmes prix revus d'une exécution à l'autre | Comptés dans `duplicates_ignored` |
| Exécutions simultanées | Deux consumers sur le même groupe | `max_active_runs=1` |

Les doublons sont donc *attendus* dans Kafka mais *jamais* dans le stockage. L'alternative
« exactly-once » native (transactions Kafka) est listée dans les améliorations : elle ne
couvrirait pas la sortie vers SQLite.

## Étape 4 : Airflow (`airflow/dags/fuel_prices_dag.py`)

```
ensure_topics >> compute_window >> extract_to_kafka >> validate_and_route
              >> load_to_storage >> monitor >> quality_gate
```

| Réglage | Valeur | Justification |
|---|---|---|
| `schedule` | `*/30 * * * *` | La source change toutes les 10 min et le besoin tolère 30 min. 48 exécutions × ~3 appels = ~150 appels/jour, loin du quota de 50 000 |
| `catchup` | `False` | L'API ne donne que l'état courant : rattraper des intervalles passés ne retrouverait pas les anciens prix |
| `max_active_runs` | 1 | Pas de consumers concurrents sur les mêmes groupes, fenêtres traitées dans l'ordre |
| `retries` | 3, backoff exponentiel de 30 s à 10 min max | Pannes transitoires de l'API ou de Kafka |
| `execution_timeout` | 15 min | Une tâche bloquée ne bloque pas les exécutions suivantes indéfiniment |
| `ensure_topics` | `retries=5` | Kafka peut démarrer après Airflow |
| `quality_gate` | `retries=0` | Une donnée mauvaise ne s'améliore pas en relançant |
| `on_failure_callback` | log JSON `task_failed` avec `alert: true` | Branchable sur un outil d'alerting |

**Exécution répétable sans doublon** : la fenêtre est calculée **uniquement** à partir de
`data_interval_start/end`, pas de `now()`. Un même run rejoué traite donc la même fenêtre. Le
fichier d'atterrissage est réécrit (pas d'ajout en fin de fichier), les métriques du run sont upsertées (`ON CONFLICT`)
et les lignes insérées avec `INSERT OR IGNORE`.

**Paramètres** (Trigger DAG w/ config) : `lookback_hours`, `simulate_api_outage`, `inject_invalid_ratio`.

## Étape 5 : qualité des données (`validation/`)

### Contrat de données : `validation/schemas/price_observation.schema.json`

| Champ | Type | Contraintes |
|---|---|---|
| `event_id` | string | sha256 hexadécimal (64 caractères), clé de dédup |
| `correlation_id` | string | UUID |
| `run_id`, `source` | string | non vide |
| `schema_version` | const | `1` |
| `station_id` | integer | 1 000 000 à 99 999 999 |
| `fuel_type` | enum | `GAZOLE, SP95, SP98, E10, E85, GPLC` |
| `price_eur` | number | > 0,30 et ≤ 5,00 (observé : 0,659 à 2,90 sur toute la France) |
| `price_updated_at`, `extracted_at` | string | `YYYY-MM-DDTHH:MM:SSZ` (UTC) |
| `postal_code` | string | `^\d{5}$` |
| `city` | string | 1 à 100 caractères |
| `department_code` | string | `^(\d{2}\|2A\|2B\|97\d)$` |
| `address` | string ou null | 300 caractères max |
| `latitude` / `longitude` | number ou null | bornes géographiques |
| (pas d'autre champ) | | `additionalProperties: false` |

Règle métier en plus du schéma : `price_updated_at` ne peut pas être dans le futur (tolérance de 15 min).

> Règle étudiée puis **écartée** : « l'identifiant de station commence par le code postal ».
> Vérifiée sur les 9 827 stations réelles, elle est fausse pour 18 stations dont les prix sont corrects.
> La rendre bloquante aurait rejeté de bonnes données : c'est une anomalie connue de la source, pas une erreur.

### Normalisation (`validation/normalize.py`)
- 1 station donne **N observations** (une par carburant distribué) : c'est le bon grain pour la question métier ;
- les prix en millièmes (ancien format, ex. `1859`) sont convertis en euros, arrondis à 3 décimales ;
- les dates (`2026-11-27 08:31:00`, `+01:00`, ...) sont converties en UTC ISO-8601 `Z` ;
- code postal sur 5 caractères, département sur 2, villes en MAJUSCULES remises en casse titre, espaces nettoyés ;
- `event_id` déterministe.

### Déduplication
1. **Dans l'exécution** : un ensemble des `event_id` déjà vus (le chevauchement de fenêtres et les republications produisent des doublons) ;
2. **Entre exécutions** : clé primaire `event_id` + `INSERT OR IGNORE`.

### DLQ (`fuel.prices.dlq`)
Chaque rejet contient le message d'origine **et** ses métadonnées d'erreur :
```jsonc
{
  "stage": "validation",                 // deserialization | normalization | validation
  "error_type": "ContractViolation",
  "errors": [{"field": "postal_code", "rule": "pattern", "message": "'ABC' does not match '^\\d{5}$'"}],
  "correlation_id": "d29fdeb1-7ade-4491-8e41-655101211530",
  "run_id": "manual__dlq_demo",
  "source_topic": "fuel.prices.raw", "source_partition": 2, "source_offset": 157,
  "source_key": "13090009",
  "failed_at": "2026-11-27T12:54:05Z",
  "original": { "...": "observation ou message brut" }
}
```
Les en-têtes Kafka contiennent aussi `error_stage` et `error_type` (filtrage sans désérialiser).
Les rejets sont archivés dans la table `rejected_messages` pour être consultés en SQL.

## Étape 6 : observabilité

- **Logs structurés** (`pipeline/logging_utils.py`) : une ligne JSON par événement, avec `ts`,
  `level`, `event`, `run_id`, `stage` et des champs métier (`records`, `attempt`, `errors`...).
  Exemple :
  `{"ts": "...", "level": "WARNING", "event": "source_request_retry", "run_id": "manual__outage_demo", "stage": "extract", "attempt": 2, "error": "HTTP 503", "sleep_s": 2.61}`
- **Identifiant de corrélation** : `correlation_id` (UUID) créé à l'extraction, propagé dans le payload,
  dans les en-têtes Kafka des 3 topics, dans la base (`price_observations`, `rejected_messages`)
  et dans les logs des rejets. `python -m pipeline.cli trace <id>` reconstitue le parcours.
- **Métriques par exécution** (table `pipeline_runs` + `data/output/metrics/run_<id>.json`) :
  volumes à chaque étape (extraits, publiés, consommés, valides, rejetés par étape, insérés,
  doublons ignorés), répartition par partition, nombre d'appels et de reprises de l'API,
  **fraîcheur** (âge du prix le plus récent), **lag** de chaque consumer group.
- **Seuils d'alerte** (configurables, `ALERT_*`) :

| Indicateur | Warning | Critical | Pourquoi ce seuil |
|---|---|---|---|
| Taux de rejet (DLQ) | ≥ 5 % | ≥ 30 % | En régime normal, il est de 0 % ; au-delà de 30 %, c'est probablement un changement de format de la source |
| Fraîcheur | ≥ 180 min | ≥ 1 440 min | La nuit, aucun prix ne change pendant 3 à 6 h (normal). 24 h sans aucun prix, c'est une source figée ou un pipeline bloqué |
| Volume extrait | < 1 | | Une fenêtre vide est possible la nuit, d'où un simple warning |
| Lag résiduel d'un consumer | > 0 | | Après chargement, tout doit être consommé |
| Reprises API | > 0 | (info) | Suivre la stabilité de la source |

Une alerte *critical* fait échouer la tâche `quality_gate`, qui apparaît en rouge dans
Airflow et déclenche `on_failure_callback`.

> Le système d'alerting complet (notifications Teams, DAG de monitoring, seuils mesurés,
> anti-fatigue) est décrit dans [05_alerting.md](05_alerting.md). Les seuils ci-dessus ont été
> affinés à partir des mesures réelles (heures actives, latence, durée des runs).
