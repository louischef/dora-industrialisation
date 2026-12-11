# Projet 08 : industrialisation du fil rouge DORA

Chaîne Big Data complète sur les logs applicatifs d'une institution financière
(contexte : règlement européen DORA, résilience opérationnelle numérique) :

**HDFS** (Data Lake en 4 zones) → **Spark** (contrôle, typage, enrichissement,
indicateurs, détection d'incidents) → **Hive** (tables externes et requêtes
analytiques) → **HBase** (accès rapides par clé).

Groupe : _Jules GRALL_, _Nadine KBAIER_, _Louis LAURENT_ (I2-APP-BDML4)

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
conf/dora.env            paramètres communs (utilisateur, chemins, base Hive, ressources Spark)
conf/docker.env          profil Docker (conteneur tp-hadoop)
conf/gateway.env         profil gateway (cluster du cours : file YARN, limites, mode cluster)
scripts/                 orchestration : 00 à 05 + run_all.sh, copie vers Docker ou la gateway
spark/jobs/              point d'entrée spark-submit
spark/src/dora_pipeline/ code du pipeline (schemas, io, quality, transforms,
                         metrics, incidents, hbase_export, audit, config)
spark/tests/             jeu de test avec lignes invalides, validation des HQL
hive/                    DDL (00 à 04), requêtes livrées (10), démo partitions (11)
hbase/                   création des tables (01), requêtes de démonstration (02)
docs/                    architecture, choix techniques, qualité, HBase, analyse, démo
results/                 sorties de référence (résumé d'exécution, requêtes)
```

## Deux modes d'exécution

Les mêmes scripts tournent dans les deux environnements du cours. Le mode est
choisi par `DORA_TARGET` (`conf/dora.env`) ; par défaut il est détecté tout
seul : `docker` si le compte est `hadoop`, `gateway` sinon.

| | Mode `docker` | Mode `gateway` |
|---|---|---|
| Où | conteneur `tp-hadoop` du TP 01 | cluster du cours, via `ssh nom.prenom@<ip_gateway>` |
| Compte HDFS | `hadoop` | `nom.prenom` (quota 5 Go, réplication 3 comprise) |
| Data Lake | `/user/hadoop/datalake` | `/user/nom.prenom/datalake` |
| Hive / HBase | `dora_hadoop` | `dora_nom_prenom` |
| Spark | YARN, `--deploy-mode client`, 1 exécuteur de 768 Mo | YARN, `--deploy-mode cluster`, file `students`, 3 exécuteurs de 1 vcore / 1536 Mo |
| ImportTsv (HBase) | MapReduce local | vrai job MapReduce sur YARN |
| Profil | `conf/docker.env` | `conf/gateway.env` |

Sur la gateway, le driver Spark tourne dans YARN (mode cluster) comme demandé
dans les TP 04 et 05, pour ne pas charger la machine partagée par la promo. Un
conteneur YARN du cluster ne peut pas dépasser 2 Go et 1 vcore : les ressources
de `conf/gateway.env` respectent cette limite (1536 Mo + 384 Mo d'overhead).

## Mode 1 : Docker (conteneur du cours `tp-hadoop`)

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

## Mode 2 : gateway Hadoop du cours

Prérequis : la clé SSH du cours (`~/.ssh/m2-hadoop-student`, créée et déclarée
au TP 01) et l'IP de la gateway donnée par l'enseignant. Vérifier l'accès :
`ssh -i ~/.ssh/m2-hadoop-student nom.prenom@<ip_gateway>` puis `whoami`.

**1. Copier le projet et les données sur la gateway** (depuis la racine du dépôt,
sur votre machine). Le projet va dans `~/dora`, le datalake dans `~/datalake` ;
les fins de ligne Windows sont converties.

```powershell
# Windows PowerShell
.\scripts\host_copy_to_gateway.ps1 -Gateway <ip_gateway> -User nom.prenom
```

```bash
# Linux / macOS
scripts/host_copy_to_gateway.sh nom.prenom@<ip_gateway>
```

Ajouter `-Run` (PowerShell) ou `--run` en 3e argument (bash) pour lancer la
chaîne dans la foulée. `-SkipDatalake` / `--skip-datalake` ne renvoie que le code
(utile après une correction : les données restent sur la gateway).

**2. Lancer toute la chaîne sur la gateway**, en arrière-plan pour qu'une
coupure SSH ne l'arrête pas :

```bash
ssh -i ~/.ssh/m2-hadoop-student nom.prenom@<ip_gateway>
cd ~/dora && nohup scripts/run_all.sh > logs/run_all.log 2>&1 &
tail -f logs/run_all.log
```

Les `source /etc/profile.d/{hadoop,spark,hive,hbase}.sh` des TP sont faits par
`conf/gateway.env`. `00_check_env.sh` affiche le quota HDFS du compte. Le job
Spark se suit dans le ResourceManager (`http://<ip_gateway>:8088`) puis le
Spark History Server (`:18080`) ; la sortie du driver est rapatriée dans
`logs/spark_*.log` avec `yarn logs`.

**3. Récupérer les sorties** dans `results/gateway/` (les sorties Docker restent
dans `results/`) :

```powershell
.\scripts\host_fetch_from_gateway.ps1 -Gateway <ip_gateway> -User nom.prenom -WithLogs
```

```bash
scripts/host_fetch_from_gateway.sh nom.prenom@<ip_gateway> --with-logs
```

Variantes :

- jeu de données du cluster déjà déposé dans HDFS par l'enseignant : le lire
  directement, sans copie locale :
  `SOURCE_HDFS_DATALAKE=/chemin/hdfs/datalake scripts/run_all.sh`
  (et `-SkipDatalake` à l'étape 1) ;
- seuil de volume de l'énoncé pour le cluster (50 000 événements par jour) :
  `scripts/run_all.sh --min-events-per-day 50000` (les arguments de `run_all.sh`
  sont transmis au job Spark). À ne pas utiliser avec le jeu Docker
  (10 000 par jour) : le quality gate serait KO ;
- forcer un mode : `DORA_TARGET=gateway` ou `DORA_TARGET=docker` ;
- tout se règle par variable d'environnement (`HDFS_USER`, `BASE_PATH`,
  `HIVE_DB`, `HBASE_NS`, `HIVE_JDBC`, `SPARK_SUBMIT_OPTS`, `YARN_QUEUE`...),
  voir `conf/dora.env` et `conf/gateway.env`.

La base Hive et le namespace HBase portent le nom du compte (`dora_<compte>`)
pour ne pas entrer en collision avec les autres groupes.

Nettoyage sur le cluster (la zone `raw` est en lecture seule) :

```bash
hdfs dfs -chmod -R u+w /user/$USER/datalake/raw && hdfs dfs -rm -r -skipTrash /user/$USER/datalake
```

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

État de validation : la chaîne complète a été exécutée de bout en bout dans
le conteneur du cours, depuis un clone neuf du dépôt : `run_all.sh` termine en
environ 11 minutes (dont 55 s pour Spark sur YARN), tous les contrôles à `OK`.
Les règles de rejet et le quality gate sont prouvés par le jeu de test
ci-dessus. Les sorties d'un run sur la gateway sont rangées à part, dans
`results/gateway/`.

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
