# Système d'alerting (Microsoft Teams)

> *« Un pipeline non observé est un pipeline non fiable. »* Le but : être prévenu sur Teams
> quand quelque chose va mal, **sans** recevoir de bruit quand tout est normal.

## 1. Vue d'ensemble

```mermaid
flowchart LR
    subgraph ING["DAG fuel_prices_ingestion (*/30)"]
        M[monitor<br/>règles du run]
        CB1[on_failure_callback<br/>échec définitif]
        CB2[on_success_callback<br/>DAG réussi]
    end
    subgraph MON["DAG pipeline_monitoring (5,20,35,50)"]
        H[check_health_and_alert<br/>fraîcheur, lag, DLQ 1 h,<br/>pipeline arrêté, run trop long]
    end
    M --> N
    CB1 --> N
    CB2 -- résout task_failed --> N
    H --> N
    N["Notifier<br/>dédup · cooldown · aggravation<br/>résolution · silence maintenance"]
    N --> T[Teams<br/>webhook Workflows<br/>Adaptive Card]
    N -. optionnel .-> S[Slack]
    N -. optionnel .-> E[Email SMTP]
    N --> F[(alerts.jsonl)]
    N --> DB[(alert_state<br/>alert_events)]
```

| Fichier | Rôle |
|---|---|
| `pipeline/alert_rules.py` | Règles : métrique → alerte (SLO, seuils warning/critical, runbook). Fonctions pures, testées |
| `pipeline/notifier.py` | Décide quoi envoyer (anti-fatigue) et envoie sur les canaux (Teams, Slack, email, fichier) |
| `airflow/dags/utils/alerte.py` | Callbacks Airflow partagés : `alert_teams`, `log_retry`, `resolve_task_alerts` (module isolé, comme dans le cours) |
| `airflow/dags/pipeline_monitoring_dag.py` | DAG de monitoring indépendant de l'ingestion |
| `monitoring/teams_webhook_mock.py` | Faux Teams local pour la démo (http://localhost:8099) |

**Pourquoi un DAG de monitoring séparé ?** Si l'ingestion s'arrête (DAG en pause, scheduler
bloqué, échecs en série), son étape `monitor` ne tourne plus et ne peut donc pas alerter.
Le DAG `pipeline_monitoring` vérifie l'ingestion *de l'extérieur*. Il est planifié aux
minutes 5/20/35/50, décalé de l'ingestion (minutes 0/30), pour ne pas mesurer un lag transitoire.

## 2. Seuils : mesurer d'abord, puis définir l'objectif

Méthode du cours : 1) mesurer la valeur **nominale** sur une période sans incident,
2) définir l'écart **inacceptable** pour le métier. Valeurs nominales mesurées sur les runs
du 27/11 au 18/12/2026 (département 13) :

| Mesure | Valeur nominale |
|---|---|
| Durée d'un run d'ingestion | ~15 s |
| Stations extraites par run (8 h–17 h, Paris) | 2 à 35 |
| Fraîcheur (âge du dernier prix en base) en journée | p95 34 min, max 64 min |
| Latence mise à jour → base (prix de la fenêtre) | médiane 26 min, p95 75 min, max 85 min |
| Taux DLQ en régime normal | 0 % |
| Mises à jour par heure | fortes de 7 h à 16 h, quelques-unes le soir, **aucune de 2 h à 5 h** |

D'où les règles (toutes configurables par variable `ALERT_*`) :

| Règle | Métrique | SLO | Warning | Critical | Évaluée par |
|---|---|---|---|---|---|
| `task_failed` | Échec **définitif** d'une tâche | 0 | — | toute tâche | callback Airflow |
| `pipeline_stale` | Âge du dernier run d'ingestion réussi | < 30 min | — | > 90 min (3 runs manqués) | monitoring |
| `dag_run_duration` | Durée d'un run d'ingestion | < 10 min | > 15 min | — | monitoring |
| `freshness` | Âge du dernier prix en base | < 60 min en journée | > 120 min (8 h–18 h) | > 360 min (8 h–18 h) ou > 24 h la nuit | les deux |
| `low_volume` | Stations extraites par run | ≥ 2 en journée | 0 en journée | — | ingestion |
| `latency_p95` | Latence p95 station → base | ≤ 90 min | > 120 min | > 240 min | ingestion |
| `dlq_rate` | Part des messages en DLQ (run / dernière heure) | 0 % | ≥ 5 % | ≥ 30 % | les deux |
| `consumer_lag_after_load` | Lag juste après chargement | 0 | > 0 | — | ingestion |
| `consumer_lag` | Lag entre deux runs | < 1 run | > 1 000 | > 5 000 | monitoring |
| `api_retries` | Reprises nécessaires sur l'API | 0 | info (logs seulement) | — | ingestion |

Choix notables :
- **Heures actives (8 h–18 h, Paris)** : la nuit, 0 station mise à jour et 4 h sans nouveau prix
  sont *normaux*. Alerter là-dessus réveillerait l'équipe pour rien (fatigue d'alerte).
  On garde seulement un garde-fou critique à 24 h.
- **Latence** : on ne compte que les prix mis à jour *dans la fenêtre*. Une station renvoie
  aussi ses autres carburants, parfois inchangés depuis des jours. Les compter donnait
  une « latence » de 9 jours, qui ne mesure pas le pipeline. Les rattrapages
  (`lookback_hours` > 3 h) ne sont pas évalués : leur latence est élevée par construction.
- **Taux DLQ sur 1 h** : dénominateur = messages routés (valides + rejetés, d'après les
  métriques des runs), et non les lignes insérées. Les doublons ignorés auraient gonflé le taux
  (41,7 % affichés au lieu de 5,5 % réels : bug trouvé pendant les tests et corrigé).

## 3. N'alerter que ce qui compte (anti-fatigue)

| Situation | Notification Teams ? |
|---|---|
| Nouvelle alerte warning/critical | ✅ tout de suite |
| L'alerte s'aggrave (warning → critical) | ✅ tout de suite |
| Toujours active, déjà notifiée il y a moins de 60 min | ❌ dédupliquée (tracée en base) |
| Toujours active depuis plus de 60 min | ✅ rappel (`ALERT_COOLDOWN_MIN`) |
| Retour à la normale | ✅ « Alerte résolue » (carte verte) |
| Retry d'une tâche | ❌ simple log `task_retry` (seul l'échec **définitif** alerte) |
| Sévérité `info` | ❌ logs uniquement |
| Maintenance planifiée (`ALERTS_SILENCED_UNTIL`) | ❌ silencée, mais tracée ; envoyée à la fin si toujours active |
| `quality_gate` échoue sur une alerte critique | ❌ pas de 2e alerte `task_failed` : `monitor` l'a déjà envoyée |
| Le canal Teams est en panne | Le pipeline continue ; erreur loggée (`alert_channel_failed`) et 3 essais |

Une alerte n'est **résolue que par l'évaluateur qui l'a levée** : le DAG de monitoring ne
clôt pas une alerte levée par un run d'ingestion, et inversement. Sinon elle « clignoterait ».
Une règle non évaluée (ex. `low_volume` la nuit) ne résout rien.

Tout est tracé dans SQLite : `alert_state` (état courant) et `alert_events` (chaque décision :
fired, escalated, reminder, suppressed, silenced, resolved, logged), plus `data/output/alerts/alerts.jsonl`.

## 4. Le message Teams

Chaque alerte est une carte complète : on doit pouvoir **comprendre et agir sans chercher ailleurs**.

| Section | Contenu |
|---|---|
| Bandeau coloré | Type (nouvelle, aggravée, rappel, résolue) · sévérité · règle, puis la phrase d'explication. Rouge = critical, jaune = warning, vert = résolue |
| Résumé | **Identifiant d'incident** (`INC-xxxxxxxx`, le même pour l'alerte, ses rappels et sa résolution), sévérité, règle, valeur mesurée et seuil, active depuis, évaluateur, environnement, horodatage |
| Contexte d'exécution | **DAG (graphe)**, run, tâche, date logique, fenêtre de données, tentative (ex. `4 / 4`), durée, opérateur, machine |
| Détails de la règle | Ex. pour la DLQ : messages valides/rejetés, rejets par champ et par règle ; pour le lag : lag par consumer group ; pour un pipeline arrêté : derniers runs |
| Erreur | Type et message de l'exception, et la fin de la pile d'appels (là où ça casse) |
| Messages concernés | Jusqu'à 5 `correlation_id` des messages rejetés, à suivre avec `pipeline.cli trace <id>` |
| À vérifier en premier | Le runbook de la règle |
| Boutons | Log de la tâche, graphe du run dans Airflow, historique du DAG, topic DLQ ou consumer groups dans Kafka UI |

La résolution reprend le même identifiant d'incident et le même contexte. Elle indique
aussi la durée de l'incident (« retour à la normale après 40 min »).

Les anciens « Incoming Webhooks » de Teams (connecteurs Office 365) sont **retirés par Microsoft**.
On utilise l'app **Workflows** (Power Automate), dont le webhook attend une **Adaptive Card** :

```json
{"type": "message",
 "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": null,
   "content": {"type": "AdaptiveCard", "version": "1.4", "body": [
     {"type": "Container", "style": "attention", "items": [
       {"type": "TextBlock", "text": "Nouvelle alerte · CRITICAL · task_failed", "weight": "Bolder"},
       {"type": "TextBlock", "text": "la tâche « extract_to_kafka » du DAG « fuel_prices_ingestion » a échoué définitivement après 4 tentative(s)"}]},
     {"type": "FactSet", "facts": [{"title": "Incident", "value": "INC-3f2a9c1e"}, "..."]},
     {"type": "TextBlock", "text": "Contexte d'exécution"},
     {"type": "FactSet", "facts": [{"title": "DAG (graphe)", "value": "fuel_prices_ingestion"},
                                   {"title": "Run", "value": "manual__demo_panne_api"}, "..."]},
     "..."],
   "actions": [{"type": "Action.OpenUrl", "title": "Ouvrir le log de la tâche", "url": "http://localhost:8090/..."},
               {"type": "Action.OpenUrl", "title": "Voir le graphe du run", "url": "http://localhost:8090/..."}]}}]}
```

### Brancher un vrai canal Teams (5 min)
1. Dans Teams, sur le canal voulu (ex. *#alertes-pipeline*) : **⋯ → Workflows**.
2. Choisir le modèle **« Publier dans un canal lorsqu'une requête webhook est reçue »**
   (*Post to a channel when a webhook request is received*).
3. Nommer le flux (ex. *Alertes pipeline carburants*), vérifier l'équipe et le canal, puis **Ajouter le flux de travail**.
4. Copier l'URL générée. Elle contient une signature (`sig=...`) : **c'est un secret**,
   qui donne le droit d'écrire dans le canal.
5. La mettre **uniquement** dans `.env` (jamais dans le code ni dans Git) :
   ```
   ALERT_TEAMS_WEBHOOK_URL=https://...powerplatform.com/.../invoke?...&sig=...
   AIRFLOW_BASE_URL=http://<adresse-d-airflow>:8090   # pour que les boutons marchent depuis Teams
   ```
6. Recharger Airflow puis envoyer un message de test :
   ```bash
   docker compose up -d --force-recreate airflow
   ```
   ```bash
   docker exec -w /opt/airflow/project fuel-airflow python -m pipeline.cli alert-test
   ```

Sans URL dans `.env`, les alertes partent sur le **faux Teams local** (service `teams-mock`),
consultable sur http://localhost:8099. Slack (`ALERT_SLACK_WEBHOOK_URL`) et email
(`ALERT_EMAIL_TO` + `SMTP_*`) restent disponibles en canaux secondaires.

## 5. Tests réalisés (18/12/2026, stack Docker réelle)

| Scénario | Commande | Résultat observé sur Teams (simulé) |
|---|---|---|
| Test du canal | `pipeline.cli alert-test` | carte « Test du canal d'alerte », `teams=ok` |
| Données invalides | trigger `inject_invalid_ratio=0.2` | **Nouvelle alerte** `dlq_rate` warning (13,2 %) |
| Même problème 1 min après | 2e trigger identique | **aucune carte** : `suppressed` (dédup, cooldown) |
| Run normal | trigger sans injection | **Alerte résolue** `dlq_rate` (carte verte) |
| Panne API persistante | trigger `outage_all_tries=true` | essais 1–3 : log `task_retry` uniquement ; essai 4 : **une** carte `task_failed` critique, avec l'exception `SourceUnavailableError` et le lien vers le log |
| Retour à la normale | trigger normal → DAG réussi | **Alerte résolue** `task_failed` |
| DAG de monitoring | trigger `pipeline_monitoring` | santé collectée (fraîcheur 51 min, lag 0, dernier succès il y a 0,8 min) ; `dlq_rate` sur 1 h = 5,5 % → warning |

Tests unitaires (`tests/test_notifier.py`, `tests/test_storage_and_alerts.py`) : format de la
carte Teams, reprise sur 503, pas de reprise sur 404, dédup/cooldown/aggravation/rappel/résolution,
silence de maintenance, canal en panne, règles jour/nuit, rattrapage ignoré pour la latence.

```bash
.venv/bin/python -m pytest -q      # 33 passed
```

## 6. Commandes utiles

```bash
.venv/bin/python -m pipeline.cli alerts --last 20
```
```bash
.venv/bin/python -m pipeline.cli health
```
```bash
docker exec fuel-airflow airflow dags trigger fuel_prices_ingestion -c '{"outage_all_tries": true, "lookback_hours": 2}'
```
- `alerts` : alertes actives et historique des décisions ;
- `health` : les mêmes vérifications que le DAG de monitoring, sans notifier ;
- le dernier trigger : démo d'un échec définitif (~5 min avec les retries).

Simuler une panne du canal Teams (les 3 prochains envois échouent) :
```bash
curl -X POST "localhost:8099/fail?count=3"
```

## 7. Limites et améliorations
- Métriques et alertes stockées dans SQLite. En production : export Prometheus (StatsD) +
  Grafana/Alertmanager, logs centralisés (Vector → Loki ou Elasticsearch).
- Pas d'escalade d'astreinte (PagerDuty / Opsgenie) pour le critique hors heures ouvrées.
- Les seuils sont fixes : une détection d'anomalie sur l'historique (volume par heure de
  la journée) serait plus fine.
- Le DAG de monitoring tourne dans le même Airflow : si le scheduler tombe, il tombe aussi.
  Un « dead man's switch » externe (healthchecks.io, Uptime Kuma) couvrirait ce cas.
