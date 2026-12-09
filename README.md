# Projet 08 : industrialisation du fil rouge DORA

Chaîne Big Data complète sur les logs applicatifs d'une institution financière
(contexte : règlement européen DORA, résilience opérationnelle numérique) :

**HDFS** (Data Lake en 4 zones) → **Spark** (contrôle, typage, enrichissement,
indicateurs, détection d'incidents) → **Hive** (tables externes et requêtes
analytiques) → **HBase** (accès rapides par clé).

Groupe : _NOM 1_, _NOM 2_, _NOM 3_ (I2-APP-BDML4)

```mermaid
flowchart LR
  subgraph HDFS["HDFS /user/&lt;id&gt;/datalake"]
    RAW["raw/<br/>CSV par jour<br/>(lecture seule)"]
    REF["reference/<br/>6 référentiels"]
    PROC["processed/<br/>Parquet"]
    AUD["audit/<br/>rejets, contrôles, runs"]
  end
  RAW --> SPARK["Spark<br/>dora_pipeline_job.py"]
  REF --> SPARK
  SPARK --> PROC
  SPARK --> AUD
  PROC --> HIVE["Hive<br/>tables externes"]
  RAW --> HIVE
  REF --> HIVE
  AUD --> HIVE
  PROC -- "hbase_staging (TSV)" --> HBASE["HBase<br/>4 tables d'accès rapide"]
```

## Ce que produit la chaîne

| Zone HDFS | Contenu | Format, partitionnement |
|---|---|---|
| `raw/application_logs` | logs fournis, jamais modifiés | CSV, `year/month/day` (fourni) |
| `reference/*` | 6 référentiels fournis | CSV |
| `processed/events` | 900 000 événements typés et enrichis | Parquet, `event_date` (1 fichier/jour) |
| `processed/app_daily_metrics` | indicateurs par jour, application, environnement | Parquet, `event_month` |
| `processed/team_daily_metrics` | indicateurs par jour et équipe, avec budget | Parquet, `event_month` |
| `processed/incidents` | 334 incidents détectés (fenêtres d'une heure) | Parquet, `event_month` |
| `processed/hbase_staging/*` | fichiers TSV chargés dans HBase | TSV |
| `audit/rejected_events` | lignes rejetées, valeurs brutes et motifs | Parquet, `source_month` |
| `audit/quality_checks` | résultat de chaque contrôle, pour chaque run | Parquet |
| `audit/runs`, `audit/run_summaries` | journal des exécutions, résumé JSON | Parquet, JSON |
| `audit/hive_checks` | contrôles shell (chargement HDFS, partitions, comptes HBase) | CSV, `check_date` |

## Structure du dépôt

```text
conf/dora.env            paramètres (utilisateur, chemins, base Hive, ressources Spark)
scripts/                 orchestration : 00 à 05 + run_all.sh, copie vers Docker
spark/jobs/              point d'entrée spark-submit
spark/src/dora_pipeline/ code du pipeline (schemas, io, quality, transforms,
                         metrics, incidents, hbase_export, audit, config)
spark/tests/             jeu de test avec lignes invalides, validation des HQL
hive/                    DDL (00 à 04), requêtes livrées (10), démo partitions (11)
hbase/                   création des tables (01), requêtes de démonstration (02)
docs/                    architecture, choix techniques, qualité, HBase, analyse, démo
results/                 sorties de référence (résumé d'exécution, requêtes)
```

## Lancer le projet sur Docker (conteneur du cours `tp-hadoop`)

Prérequis : le conteneur du TP 01 démarré (`docker compose up -d` dans
`big-data/tp/01-big-data-hadoop`) et le dépôt de l'enseignant cloné à côté de
celui-ci (pour le répertoire `datalake/`).

**1. Copier le projet et les données dans le conteneur** (depuis la racine du dépôt) :

```powershell
# Windows PowerShell
.\scripts\host_copy_to_docker.ps1 -Datalake "..\big-data\tp\08-dora-industrialisation\datalake"
```

```bash
# Linux / macOS
scripts/host_copy_to_docker.sh ../big-data/tp/08-dora-industrialisation/datalake
```

**2. Lancer toute la chaîne** (utilisateur `hadoop`, compter 10 à 20 minutes) :

```bash
docker exec -it --user hadoop tp-hadoop bash -l -c \
  'cd /opt/dora && LOCAL_DATALAKE=/tmp/datalake scripts/run_all.sh'
```

**3. Récupérer les sorties** (requêtes Hive, accès HBase, résumé du run) :

```bash
docker cp tp-hadoop:/opt/dora/results ./results
```

Étape par étape (utile pour la démo) :

| Script | Rôle |
|---|---|
| `scripts/00_check_env.sh` | vérifie HDFS, YARN, HiveServer2, HBase |
| `scripts/01_load_hdfs.sh` | dépose `datalake/` dans HDFS sans écraser `raw`, contrôle fichiers et octets |
| `scripts/02_run_spark.sh [--months 2026-02]` | lance le pipeline Spark (tous les mois par défaut) |
| `scripts/03_create_hive.sh` | crée la base et les tables, répare les partitions, compare partitions Hive et dossiers HDFS |
| `scripts/04_load_hbase.sh` | crée les tables HBase et les charge (ImportTsv) |
| `scripts/05_run_queries.sh` | exécute les requêtes Hive livrées et les accès HBase, sorties dans `results/` |

## Lancer sur le cluster

Mêmes scripts, depuis le nœud d'accès, après avoir déposé le jeu de données du
cluster en local :

```bash
LOCAL_DATALAKE=~/datalake \
SPARK_SUBMIT_OPTS="--num-executors 4 --executor-memory 2g --executor-cores 2" \
SHUFFLE_PARTITIONS=48 \
scripts/run_all.sh
```

`HDFS_USER`, `BASE_PATH`, `HIVE_DB`, `HBASE_NS` et `HIVE_JDBC` se règlent de la
même façon (voir `conf/dora.env`). La base Hive et le namespace HBase portent le
nom du compte (`dora_<compte>`) pour ne pas entrer en collision avec les autres
groupes.

## Tests hors cluster

```bash
pip install pyspark==3.5.8
cd spark && (cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline)
# 1. pipeline complet en local sur le jeu fourni
spark-submit --master local[2] --py-files dora_pipeline.zip jobs/dora_pipeline_job.py \
  --base-path file:///chemin/absolu/datalake
# 2. preuve des règles de rejet (le jeu fourni ne contient aucune ligne invalide)
python3 tests/make_test_datalake.py /chemin/datalake /tmp/testlake
spark-submit --master local[2] --py-files dora_pipeline.zip jobs/dora_pipeline_job.py \
  --base-path file:///tmp/testlake --min-events-per-day 0 --max-reject-ratio 0.5
# 3. validation des scripts HQL avec Spark SQL (mode Hive)
python3 tests/validate_hql_with_spark.py /chemin/absolu/datalake
```

État de validation : le pipeline Spark, les règles de rejet, le quality gate,
le retraitement idempotent d'un mois et tous les scripts HQL ont été exécutés
en local (Spark 3.5.8, même version que le conteneur). Les scripts shell, le
chargement HBase (ImportTsv) et l'exécution sous beeline (Hive 4, moteur
MapReduce) sont à valider dans le conteneur : voir `docs/07_demo_10min.md`,
section « Répétition ».

## Documentation

| Document | Contenu |
|---|---|
| [docs/01_architecture.md](docs/01_architecture.md) | zones HDFS, flux, composants, lien avec DORA |
| [docs/02_modele_donnees.md](docs/02_modele_donnees.md) | schémas, champs obligatoires, tables Hive |
| [docs/03_choix_techniques.md](docs/03_choix_techniques.md) | partitionnement, format, performance, limites |
| [docs/04_qualite_audit.md](docs/04_qualite_audit.md) | règles de rejet, alertes, contrôles, traces d'exécution |
| [docs/05_hbase.md](docs/05_hbase.md) | cas d'accès, tables, RowKey, familles, limites |
| [docs/06_analyse_resultats.md](docs/06_analyse_resultats.md) | indicateurs observés et interprétation |
| [docs/07_demo_10min.md](docs/07_demo_10min.md) | déroulé de la démonstration et questions probables |
