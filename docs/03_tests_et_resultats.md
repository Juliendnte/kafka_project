# Étape 7 : tests et résultats

Résultats obtenus le 27/11/2026 sur la stack Docker locale, avec l'API réelle et le département 13.

## 1. Tests unitaires (`pytest`) : 33 tests

```bash
.venv/bin/python -m pytest -q      # 33 passed
```

| Fichier | Ce qui est vérifié |
|---|---|
| `tests/test_connector.py` | reprise sur 503, timeout puis 429 avant succès ; abandon après `max_retries` ; **aucune** reprise sur 400 ; clé API en en-tête ; pagination sur 3 pages (offsets 0/2/4) ; refus au-delà de 10 000 ; clause `where` incrémentale ; structure des messages (1 `correlation_id` par message) ; panne simulée |
| `tests/test_validation.py` | données réelles valides ; règles de normalisation (millièmes, fuseaux, code postal, casse) ; `event_id` déterministe ; **chaque type de corruption est détecté** ; métadonnées d'erreur explicites |
| `tests/test_storage_and_alerts.py` | insertion idempotente (rejeu = 0 ligne) ; règles d'alerte (jour/nuit, rattrapage, santé) |
| `tests/test_notifier.py` | carte Teams, reprises du webhook, dédup, cooldown, aggravation, résolution, silence, canal en panne |

Les scénarios d'alerte Teams sont détaillés dans [05_alerting.md](05_alerting.md#5-tests-réalisés-18122026-stack-docker-réelle).

## 2. Exécution de bout en bout

| Run | Fenêtre | Stations extraites | Prix valides | Rejetés | Insérés | Doublons ignorés | Statut |
|---|---|---|---|---|---|---|---|
| `cli__first_load` (CLI, chargement initial sur 48 h) | 25/11 12:51 → 27/11 12:51 | 199 | 702 | 0 | **702** | 0 (+731 doublons éliminés dans l'exécution) | ok |
| `scheduled__2026-11-27T12:00` (planifié) | 11:00 → 12:30 | 8 | 29 | 0 | 0 | 29 | ok |
| `manual__outage_demo` | 2 h | 25 | 92 | 0 | 0 | 92 | ok (au 2e essai) |
| `manual__dlq_demo` | 3 h | 35 | 114 | **16** | 0 | 114 | warning (taux DLQ 12,3 %) |

Les 7 tâches du DAG sont en `success` pour chaque run. La répartition par partition est
vérifiée avec `python kafka/scripts/check_distribution.py` :

```
fuel.prices.raw  (consumer group fuel-validator, lag = 0)
  partition 0:     169 msg   35.6%
  partition 1:     132 msg   27.8%
  partition 2:     174 msg   36.6%
fuel.prices.validated  (consumer group fuel-loader, lag = 0)
  partition 0:     601 msg   36.7%
  partition 1:     447 msg   27.3%
  partition 2:     591 msg   36.1%
fuel.prices.dlq  (consumer group fuel-dlq-archiver, lag = 0)
  partition 0:      16 msg  100.0%
```
Le consumer d'inspection montre que les messages d'une même clé (`13002007`) sont tous dans la
même partition (2), ce qui garantit leur ordre.

## 3. Scénario d'erreur n°1 : API indisponible, puis reprise

```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion \
  -r manual__outage_demo -c '{"simulate_api_outage": true, "lookback_hours": 2}'
```
Log de `extract_to_kafka`, **essai 1** (`airflow/logs/.../attempt=1.log`) :
```
fault_injection_api_outage_enabled
source_request_retry  attempt=1  error="HTTP 503"  sleep_s≈1
source_request_retry  attempt=2  error="HTTP 503"  sleep_s≈2
source_request_retry  attempt=3  error="HTTP 503"  sleep_s≈4
source_request_retry  attempt=4  error="HTTP 503"  sleep_s≈8
source_unavailable    -> SourceUnavailableError -> tâche UP_FOR_RETRY
```
**Essai 2** (30 s plus tard, retry Airflow) : `extract_done extracted_records=25`, puis
`Marking task as SUCCESS`. Les tâches suivantes s'exécutent normalement.

## 4. Scénario d'erreur n°2 : données invalides et DLQ

```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion \
  -r manual__dlq_demo -c '{"inject_invalid_ratio": 0.2, "lookback_hours": 3}'
```
On a corrompu 7 stations sur 35, plus 1 message JSON tronqué. Résultat : **16 messages en DLQ**, 114 prix
valides chargés, alerte `dlq_rate = 0.1231 ≥ 0.05` (warning).

| Étape | Règle | Exemple de message |
|---|---|---|
| validation | `exclusiveMinimum` | `-1.5 is less than or equal to the minimum of 0.3` |
| validation | `maximum` | `42.0 is greater than the maximum of 5.0` |
| validation | `type` | `None is not of type 'integer'` (station_id manquant) |
| validation | `pattern` | `'ABC' does not match '^\d{5}$'` |
| validation | `not_in_future` | `date de mise à jour dans le futur : 2099-01-01T00:00:00Z` |
| deserialization | `json` | `Expecting ',' delimiter: line 1 column 21` |

Une station au code postal invalide produit 4 rejets (un par carburant) avec le **même**
`correlation_id`. Traçabilité :
```bash
.venv/bin/python -m pipeline.cli trace d29fdeb1-7ade-4491-8e41-655101211530
#  0 observation chargée, 4 rejets en DLQ (étape, règle, topic/partition/offset source)
grep -rl d29fdeb1-7ade-4491-8e41-655101211530 airflow/logs/
#  .../run_id=manual__dlq_demo/task_id=validate_and_route/attempt=1.log
```

## 5. Scénario n°3 : relance d'un run (idempotence)

```bash
docker exec fuel-airflow airflow tasks clear fuel_prices_ingestion \
  -s 2026-11-27T12:00:00 -e 2026-11-27T12:00:00 -y
```
Le run est entièrement ré-exécuté (même fenêtre, ré-extraction, republication dans Kafka) :
**702 lignes avant, 702 lignes après**, avec `inserted=0, duplicates_ignored=29`.

Pendant les tests, le DAG planifié et la CLI ont aussi tourné **en même temps** sur les mêmes
consumer groups, ce qui a créé des doublons dans `fuel.prices.validated` (1 639 messages pour 702
prix distincts). La base est restée exacte : 702 lignes, 702 `event_id` distincts. C'est la
démonstration concrète de l'at-least-once avec une sortie idempotente.

## 6. Vérification des données produites

```bash
sqlite3 data/output/fuel_prices.db "SELECT COUNT(*), COUNT(DISTINCT event_id) FROM price_observations"
# 702|702
.venv/bin/python -m pipeline.cli report --fuel GAZOLE --top 5
```
```
Top 5 des stations les moins chères (GAZOLE, dernier prix connu) :
  1.901 €  Istres        22 Avenue Félix GOUIN
  1.901 €  Fos-sur-Mer   Zone Indust. Sect. 83 Rn 568
  ...
Prix moyen GAZOLE par ville :
  Istres         3 stations  moy 1.924  min 1.901  max 1.936
  Fos-sur-Mer    4 stations  moy 1.975  min 1.901  max 2.158   <- 0,257 €/L d'écart
```
