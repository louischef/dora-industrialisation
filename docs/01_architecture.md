# 1. Architecture

## Contexte

Le règlement DORA (UE 2022/2554, applicable depuis le 17 janvier 2025) impose
aux entités financières de maîtriser leurs risques informatiques : détecter et
classer les incidents, tenir des objectifs de disponibilité, de RTO et de RPO,
et pouvoir prouver a posteriori ce qui s'est passé. Le Data Lake de ce projet
sert de **stockage à froid** des journaux techniques et produit les éléments
d'analyse et de preuve. Le monitoring temps réel est hors périmètre.

Ce que DORA implique concrètement dans nos choix :

| Exigence | Traduction technique |
|---|---|
| Conserver la preuve brute | zone `raw` immuable, jamais réécrite, passée en lecture seule |
| Détecter et classer les incidents | détecteurs Spark sur fenêtres d'une heure, sévérité CRITICAL/MAJOR/MINOR |
| Suivre la disponibilité contractuelle | disponibilité et budget d'erreur calculés contre `sla_contracts` |
| Expliquer un traitement | identifiant de run, résumé JSON, contrôles qualité historisés, rejets conservés |
| Retrouver vite un incident ou une requête | HBase, accès par clé en quelques millisecondes |

## Zones du Data Lake

```text
/user/<id>/datalake
├── raw/application_logs/year=YYYY/month=MM/day=DD/application_logs.csv
├── reference/{applications,teams,team_budgets,services,sla_contracts,deployments}/*.csv
├── processed/
│   ├── events/event_date=YYYY-MM-DD/part-*.parquet
│   ├── app_daily_metrics/event_month=YYYY-MM/
│   ├── team_daily_metrics/event_month=YYYY-MM/
│   ├── incidents/event_month=YYYY-MM/
│   └── hbase_staging/{incidents,app_status,app_events,request_index}/
└── audit/
    ├── rejected_events/source_month=YYYY-MM/
    ├── quality_checks/          (1 fichier par run)
    ├── runs/                    (1 ligne par run)
    ├── run_summaries/<run_id>.json
    └── hive_checks/check_date=YYYY-MM-DD/
```

| Zone | Qui écrit | Règle |
|---|---|---|
| `raw` | chargement initial uniquement (`01_load_hdfs.sh`) | jamais écrasée : le script refuse de recharger une zone déjà présente, puis la passe en lecture seule. Le job Spark contient un garde-fou qui lève une erreur si un chemin d'écriture pointe dans `raw`. |
| `reference` | chargement initial | idem |
| `processed` | job Spark | recalculable à tout moment depuis `raw` + `reference` |
| `audit` | job Spark et scripts shell | ajout uniquement (append) pour les contrôles et les runs |

Remarque honnête : dans le conteneur Docker, `hadoop` est le super-utilisateur
HDFS, les droits ne l'arrêtent donc pas. Sur le cluster (comptes étudiants),
le `chmod` protège réellement la zone.

## Rôle de chaque composant

| Composant | Rôle dans le projet | Pourquoi lui |
|---|---|---|
| HDFS | stockage des 4 zones | stockage distribué, répliqué, adapté aux gros fichiers lus séquentiellement |
| YARN | exécution de Spark (et de MapReduce pour Hive) | partage des ressources du cluster |
| Spark | contrôle, typage, jointures, agrégations, détection | traitement distribué en mémoire, API DataFrame, écrit nativement du Parquet |
| Hive | tables externes SQL sur toutes les zones | requêtes analytiques en SQL sans copier les données, catalogue partagé |
| HBase | 4 tables d'accès par clé | lecture d'une ligne en quelques ms, ce que Hive ne sait pas faire |

## Déroulé d'une exécution

1. `01_load_hdfs.sh` : dépôt de `datalake/` dans HDFS, contrôle nombre de fichiers et d'octets.
2. `02_run_spark.sh` : le job
   - liste les dossiers `day=` présents et ne lit que les mois demandés ;
   - type et contrôle chaque ligne, écrit les rejets dans `audit/` ;
   - applique le **quality gate** : si le taux de rejet dépasse 5 %, `processed` n'est pas mis à jour ;
   - enrichit, calcule les indicateurs, détecte les incidents, prépare HBase ;
   - écrit les contrôles, le journal du run et le résumé JSON.
3. `03_create_hive.sh` : DDL, `MSCK REPAIR`, comparaison partitions Hive / dossiers HDFS.
4. `04_load_hbase.sh` : création des tables, chargement ImportTsv, comparaison des comptes.
5. `05_run_queries.sh` : requêtes livrées, sorties dans `results/`.

L'unité de retraitement est **le mois** : `02_run_spark.sh --months 2026-02`
recalcule et remplace uniquement les sorties de février (idempotent, vérifié :
les totaux restent identiques après un second passage).
