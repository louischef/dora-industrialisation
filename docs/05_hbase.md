# 5. Modèle HBase

## Principe

HBase ne sert qu'aux **lectures par clé** que Hive ne sait pas faire
rapidement (Hive lance un job pour chaque requête). On n'y met **pas** une
copie du Data Lake : seulement ce qui doit être lu en quelques millisecondes.

| Table | Lignes (jeu Docker) | Part des 900 000 événements |
|---|---:|---:|
| `incidents` | 334 | |
| `app_status` | 84 (12 applications × 7 jours, en versions) | |
| `app_events` | 20 427 | 2,3 % |
| `request_index` | 20 427 | 2,3 % |

Les tables sont rechargeables à tout moment depuis
`processed/hbase_staging` : HBase est une **vue d'accès**, la source de vérité
reste HDFS.

## Cas d'accès retenus

| # | Besoin | Table | Opération |
|---|---|---|---|
| 1 | retrouver un incident par son identifiant | `incidents` | `get` |
| 1 bis | incidents d'une journée | `incidents` | `scan` sur préfixe de date |
| 2 | dernier statut connu d'une application, et son historique | `app_status` | `get` (+ `VERSIONS`) |
| 3 | événements d'une application sur une période courte | `app_events` | `scan` sur une plage de clés |
| 4 | retrouver une requête par `request_id` | `request_index` puis `app_events` | 2 `get` |
| 5 | dépassements SLA récents d'une application | `app_events` | `scan` inversé + filtre |

Commandes exactes : `hbase/02_requetes_demo.hbase` (les clés citées existent
avec le jeu Docker).

## Tables, RowKey et familles

### `incidents`

- **RowKey** : `incident_id` = `INC-20260214-13-payment-api-ERROR_BURST`
- **Pourquoi** : l'identifiant est connu de l'utilisateur (il vient de Hive,
  d'une alerte ou d'un ticket). Il commence par la date, donc les incidents
  d'un jour sont contigus (`ROWPREFIXFILTER => 'INC-20260222'`). Il est
  déterministe : relancer le job réécrit la même ligne au lieu de créer un
  doublon.
- **Familles** : `d` (description : type, sévérité, application, fenêtre,
  mesure, seuil, statut) et `l` (liens : `request_id` exemples, dossier HDFS,
  partition Hive, règle, `run_id`). `l` est lue moins souvent, la séparer
  évite de la charger quand on n'affiche que la description.
- **Écriture séquentielle** (clé commençant par une date) : acceptable ici,
  quelques centaines de lignes par trimestre.

### `app_status`

- **RowKey** : `app_id` (12 lignes).
- **Versions** : une version par jour, horodatée à 23:59:59 du jour
  (`HBASE_TS_KEY`). `get` renvoie le dernier statut ; `VERSIONS => 7` renvoie
  la semaine. La famille garde 31 versions.
- **Famille** : `s` unique (tout est lu ensemble).
- **Contenu** : santé (GREEN, ORANGE, RED), dernier événement (heure, statut,
  sévérité), taux de 5xx, disponibilité, part hors SLA, p95, nombre
  d'incidents, dossier HDFS du jour.
- Règle de santé : RED si 5xx ≥ 10 % ou au moins 2 incidents dans la journée ;
  ORANGE si 5xx ≥ 9 %, hors SLA ≥ 32 % ou 1 incident ; GREEN sinon. Seuils
  relatifs à la normale observée (5xx autour de 8 %, hors SLA autour de 30 %).

### `app_events`

- **Périmètre** : production, 7 derniers jours (`--hbase-days`), et seulement
  les événements à investiguer (5xx, hors SLA, ou sévérité WARN/ERROR).
- **RowKey** : `app_id#yyyyMMddHHmmss#request_id`
  ex. `payment-api#20260228222324#req-20260228-00002061`
  - `app_id` en tête : tous les événements d'une application sont contigus ;
  - puis la date-heure : une période courte = une plage de clés
    (`STARTROW => 'payment-api#2026022806'`, `STOPROW => 'payment-api#2026022807'`) ;
  - puis `request_id` : unicité si deux événements tombent à la même seconde.
- **Plus récent d'abord** : scan `REVERSED => true`. On n'a pas utilisé de
  timestamp inversé dans la clé (comme dans le TP 07) pour garder des clés
  lisibles en démonstration ; le scan inversé donne le même résultat.
- **Points chauds** : la table est pré-découpée en 6 régions sur l'initiale
  des applications (`SPLITS => ['c','f','m','p','t']`), les écritures sont
  donc réparties dès le départ.
- **Familles** : `e` (champs d'investigation : statut, sévérité, durée, SLA,
  code d'erreur, endpoint, dépendance, version, pod) et `l` (lignage :
  `trace_id`, dossier HDFS).
- **TTL** : 30 jours. HBase purge lui-même la fenêtre chaude ; l'historique
  complet reste dans HDFS.

### `request_index`

- **RowKey** : `<2 derniers chiffres du request_id>#<request_id>`
  ex. `61#req-20260228-00002061`
- **Pourquoi un sel** : les `request_id` sont séquentiels
  (`req-AAAAMMJJ-00000001`, `...02`...). En clé brute, toutes les écritures
  du jour iraient dans la même région. Les 2 derniers chiffres répartissent
  les clés sur 100 préfixes (5 régions pré-découpées) et restent
  **calculables** par l'utilisateur : pas besoin de scan pour retrouver une
  requête.
- **Famille** : `r` unique : application, date, heure, statut, sévérité, durée,
  pointeur `app_events_rowkey` vers la ligne détaillée, dossier HDFS.
- **TTL** : 30 jours.

## Liens avec HDFS et Hive

Chaque ligne HBase pointe vers la donnée complète :

| Table | Lien | Usage |
|---|---|---|
| `incidents` | `l:events_hdfs_path`, `l:hive_partition`, `l:sample_request_ids` | ouvrir les événements du jour dans Hive (`WHERE event_date = ...`) |
| `app_status` | `s:events_hdfs_path` | idem |
| `app_events` | `l:hdfs_partition`, `l:trace_id` | détail complet dans `events`, corrélation par trace |
| `request_index` | `r:app_events_rowkey`, `r:hdfs_partition` | saut direct vers `app_events` puis vers HDFS |

## Chargement

Spark relit la zone `processed` publiée (tous les mois, pas seulement ceux du run) et écrit un dossier TSV par table dans `processed/hbase_staging/<table>`
avec un fichier `_importtsv_columns.txt` qui décrit les colonnes (ignoré par
MapReduce car il commence par `_`). `scripts/04_load_hbase.sh` lance
`ImportTsv` avec ce mapping : la correspondance colonne → famille:qualifier
n'est définie qu'à un seul endroit (`spark/src/dora_pipeline/hbase_export.py`).
Si ImportTsv n'est pas utilisable, le script bascule sur des `put` générés
(mode `HBASE_LOAD_MODE=shell`, limité à 3 000 lignes par table).

## Limites du modèle

| Limite | Conséquence | Contournement |
|---|---|---|
| `request_index` ne couvre que les événements à investiguer des 7 derniers jours | une requête réussie ou ancienne n'est pas dans HBase | Hive : la date est dans le `request_id` (`req-20260115-...`), donc `WHERE event_date = '2026-01-15' AND request_id = ...` ne lit qu'une partition |
| Pas d'accès par équipe ou par code d'erreur sans scan | HBase n'a pas d'index secondaire | table supplémentaire avec une autre RowKey si le besoin devient fréquent, ou Hive |
| Le filtre SLA du cas 5 est appliqué côté serveur sur les lignes de la plage | coût proportionnel à la plage lue | plage courte (1 jour) ; table dédiée si besoin |
| `app_status` : la santé repose sur des seuils fixes | sensibilité dépendante du calibrage | seuils par application |
| Clés d'incidents séquentielles | écritures concentrées sur une région | sans impact à ce volume ; sel si des milliers d'incidents par jour |
| Pas de table Hive sur HBase (HBaseStorageHandler) | pas de jointure SQL directe Hive ↔ HBase | possible avec le connecteur hive-hbase, non nécessaire ici |
