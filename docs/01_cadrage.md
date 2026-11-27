# Étape 1 : cadrer le besoin

## 1. Contexte métier et question analytique

Le carburant est un poste de dépense important pour les ménages et les flottes (artisans,
livreurs, collectivités). Dans les Bouches-du-Rhône, l'écart entre la station la moins chère
et la plus chère dépasse souvent **0,25 €/L** pour un même carburant (plus de 12 € sur un plein de 50 L).

Depuis 2007, chaque station a l'obligation légale de déclarer ses prix. Le Ministère de
l'Économie publie ces déclarations en open data, quasiment en temps réel.

> **Question analytique** : *pour un carburant donné, quelles sont les stations les moins chères
> du département et comment leurs prix évoluent-ils dans le temps (fréquence et amplitude des
> changements, écarts entre communes) ?*

Utilisateurs visés : un service d'aide à la décision (comparateur, alerte « prix bas »), un
gestionnaire de flotte qui choisit où faire le plein, un analyste qui étudie la dispersion des prix.

Pour y répondre, il faut **historiser** les prix. L'API ne donne que le *dernier* prix connu :
sans pipeline d'ingestion, l'historique est perdu.

## 2. Description de la source

| Caractéristique | Valeur |
|---|---|
| Producteur | Ministère de l'Économie (DGEC / DGCCRF), via data.economie.gouv.fr |
| Jeu de données | `prix-des-carburants-en-france-flux-instantane-v2` |
| Accès | API REST **OpenDataSoft Explore v2.1** (`GET /catalog/datasets/{id}/records`) |
| Format | JSON : 1 enregistrement = 1 station, avec le dernier prix de chaque carburant (`gazole_prix`, `gazole_maj`, ...) et des champs semi-structurés (`prix`, `horaires`, `services` sont des chaînes JSON imbriquées) |
| Authentification | Aucune (API publique). Clé API **optionnelle** (`Authorization: Apikey ...`) pour augmenter les quotas |
| Fréquence de rafraîchissement | Toutes les ~10 minutes côté producteur ; réponses mises en cache 5 min (`Cache-Control: max-age=300`) |
| Volume | 9 827 stations en France, **274 dans le 13** ; ~3 Ko JSON par station ; ~800 changements de prix par jour dans le 13, ~30 000 en France |
| Filtrage | Langage ODSQL dans `where` (département, dates de mise à jour) : permet l'extraction **incrémentale** |
| Pagination | `limit` ≤ **100**, `offset` + `limit` ≤ **10 000** |
| Quotas | 50 000 appels/jour (en-têtes `X-RateLimit-*`) |

**Limites identifiées** (vérifiées sur les données réelles) :
- pas d'historique : seule la dernière valeur par station et par carburant est exposée ;
- pas de push (webhook, CDC) : il faut interroger la source régulièrement (*polling*) ;
- l'offset est plafonné à 10 000 : impossible de paginer toute la France en une requête, il faut découper (par département ou par fenêtre de temps) ;
- qualité variable : 4 stations sans département ni ville, 18 stations sur 9 827 dont
  l'identifiant ne correspond pas au code postal, ruptures de stock codées à part,
  ancien format des prix en millièmes d'euro ;
- disponibilité non garantie (pas de SLA) : il faut gérer les erreurs 5xx, 429 et les timeouts.

## 3. Volume, vélocité, variété

| V | Caractérisation | Conséquence |
|---|---|---|
| **Volume** | Faible : de quelques dizaines à quelques centaines de stations mises à jour par fenêtre de 30 min (~0,1 à 1 Mo). Moins de 10 Mo par jour pour la France entière | Une seule machine suffit ; pas besoin de Spark. Kafka sert au découplage et à la reprise, pas à la montée en charge |
| **Vélocité** | Modérée : la source change toutes les 10 min ; une station change ses prix de 0 à 3 fois par jour. Une latence de 30 min suffit pour la question posée | Micro-batch périodique plutôt que streaming continu |
| **Variété** | Semi-structurée : JSON plat, mais avec des champs JSON *dans des chaînes* (`prix`, `horaires`), des colonnes nullables selon les carburants distribués et des formats de date hétérogènes | Normalisation explicite et **contrat de données** (JSON Schema) avant chargement |

## 4. Choix du pattern d'ingestion

**Pattern retenu : ingestion incrémentale par micro-batch (polling planifié), avec
transport via un bus de messages (Kafka).**

Pourquoi :
1. **Source en *pull* uniquement** (API REST, sans webhook ni CDC) : on ne peut pas recevoir les changements en push, il faut interroger l'API.
2. **Extraction incrémentale plutôt que complète** : la source expose les dates de mise à
   jour (`*_maj`) et permet de filtrer dessus. On ne récupère que les stations modifiées dans
   la fenêtre `[début, fin[`, soit ~8 à 35 stations au lieu de 274 par exécution. Cela économise le quota et
   respecte la limite d'offset.
3. **Micro-batch plutôt que streaming** : la source ne change que toutes les ~10 min et le
   besoin métier tolère 30 min de latence. Un consommateur en continu n'apporterait rien et
   coûterait plus cher à exploiter.
4. **Kafka entre l'extraction et le traitement** : découplage (l'API peut tomber sans bloquer
   la validation, et inversement), rejeu possible (rétention de 7 jours), séparation propre des flux
   (brut / valide / rejeté) et possibilité d'ajouter d'autres consommateurs (alerting temps réel,
   data lake) sans toucher au connecteur.
5. **Fenêtres qui se chevauchent + idempotence** : chaque exécution relit `lookback_hours` (1 h par
   défaut) avant son intervalle, pour rattraper les publications tardives. Les doublons créés
   sont éliminés par une clé déterministe (`event_id`).

Alternatives écartées :
- **Full load à chaque exécution** : 274 stations × 48 exécutions par jour, soit 95 % de données inchangées, et la France entière dépasse la limite des 10 000 ;
- **Streaming continu (consumer permanent + polling toutes les minutes)** : la source ne change pas plus vite, c'est plus complexe sans bénéfice métier ;
- **Export CSV quotidien** (`/exports/csv`) : simple, mais on perd l'historique intra-journalier.

## 5. Schéma d'architecture

```mermaid
flowchart LR
    API[(API OpenDataSoft<br/>prix carburants)]
    subgraph Airflow["Airflow : DAG fuel_prices_ingestion (*/30 min)"]
        T0[ensure_topics] --> T1[compute_window]
        T1 --> T2[extract_to_kafka<br/><i>connecteur</i>]
        T2 --> T3[validate_and_route<br/><i>normalise, valide, dédup</i>]
        T3 --> T4[load_to_storage]
        T4 --> T5[monitor<br/><i>métriques + alertes</i>]
        T5 --> T6[quality_gate]
    end
    subgraph Kafka["Kafka (KRaft)"]
        R[[fuel.prices.raw<br/>3 partitions, clé station_id]]
        V[[fuel.prices.validated<br/>3 partitions, clé station_id]]
        D[[fuel.prices.dlq<br/>1 partition]]
    end
    API -- "HTTPS + reprises<br/>pagination, where incrémental" --> T2
    T2 -- landing JSONL --> IN[(data/input)]
    T2 --> R
    R --> T3
    T3 -- valides --> V
    T3 -- invalides + métadonnées d'erreur --> D
    V --> T4
    D --> T4
    T4 -- "INSERT OR IGNORE (event_id)" --> DB[(SQLite<br/>data/output/fuel_prices.db)]
    T5 --> M[(data/output/metrics<br/>+ table pipeline_runs)]
```

Chaque composant est **découplé** :
- le connecteur (`connectors/`) ne connaît pas Kafka ;
- la validation (`validation/`) ne connaît ni l'API ni Kafka ;
- les étapes (`pipeline/steps.py`) ne dépendent pas d'Airflow : le DAG ne fait que les
  orchestrer, et elles peuvent tourner sans lui (`python -m pipeline.cli run`).
