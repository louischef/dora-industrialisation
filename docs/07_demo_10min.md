# 7. Démonstration de 10 minutes

## Avant le jour J : répétition dans le conteneur

La chaîne complète prend environ 11 minutes dans Docker (645 s mesurées, dont 55 s pour Spark) : elle se lance
**avant** la présentation. En live, on ne relance qu'un mois.

Checklist (à faire au moins une fois avant vendredi) :

- [ ] `docker compose up -d` dans `big-data/tp/01-big-data-hadoop`, attendre l'état `healthy`
- [ ] `scripts/host_copy_to_docker.ps1` puis `run_all.sh` (voir README)
- [ ] `results/hive_requetes_livrables.txt`, `results/hive_partitions_demo.txt` et `results/hbase_requetes_demo.txt` remplis
- [ ] contrôles `audit_hive_checks` tous `OK` (partitions Hive = dossiers HDFS, comptes HBase)
- [ ] pousser `results/` sur GitHub
- [ ] ouvrir à l'avance 4 terminaux `docker exec -it --user hadoop tp-hadoop bash -l` et les onglets NameNode (9870), YARN (8088), Spark History (18080), HBase (16010)

Variante gateway du cluster (mode `gateway`, voir README) :

- [ ] `ssh -i ~/.ssh/m2-hadoop-student nom.prenom@<ip_gateway>` fonctionne, `whoami` correct
- [ ] `scripts/host_copy_to_gateway.ps1 -Gateway <ip_gateway> -User nom.prenom -Run`, puis suivre `~/dora/logs/run_all.log`
- [ ] `scripts/host_fetch_from_gateway.ps1 ... -WithLogs` : sorties dans `results/gateway/`
- [ ] ouvrir 4 terminaux SSH (`cd ~/dora`) et les onglets `http://<ip_gateway>:` 9870, 8088, 18080, 16010
- [ ] le jour J, lancer le run complet tôt : la file YARN `students` est partagée par toute la promo

En cas de problème :

| Symptôme | Action |
|---|---|
| Spark manque de mémoire sur YARN (Docker) | `SPARK_MASTER=local[2] scripts/02_run_spark.sh` |
| Gateway : application YARN bloquée en `ACCEPTED` | la file `students` est pleine : attendre, ou réduire (`SPARK_SUBMIT_OPTS="--queue students --num-executors 1 --executor-cores 1 --executor-memory 1536m --driver-memory 1g"`) ; ne pas passer en `local[2]` sur la gateway partagée |
| Gateway : quota HDFS dépassé | `hdfs dfs -count -q -h /user/$USER`, vider la corbeille (`hdfs dfs -expunge`) |
| ImportTsv échoue | le script bascule seul en mode `put` (3 000 lignes par table) ; forcer avec `HBASE_LOAD_MODE=shell` |
| HiveServer2 lent à démarrer | attendre que le port 10000 réponde (`00_check_env.sh`) |
| Fichiers `.sh` en CRLF (Windows) | `host_copy_to_docker.ps1` les convertit ; sinon `sed -i 's/\r$//' scripts/*.sh` |

## Déroulé (3 personnes)

| Temps | Qui | Contenu | À l'écran |
|---|---|---|---|
| 0:00 à 1:00 | Personne 1 | Contexte DORA, objectif : stocker à froid, prouver, détecter, retrouver vite | slide architecture |
| 1:00 à 2:30 | Personne 1 | Data Lake : 4 zones, raw immuable, chargement contrôlé | `hdfs dfs -ls -R /user/hadoop/datalake \| head -30`, `hdfs dfs -ls .../raw` (droits `r-x`), UI NameNode |
| 2:30 à 5:00 | Personne 2 | Spark : lancer `scripts/02_run_spark.sh --months 2026-02` (tourne pendant qu'on parle), structure du code, typage, règles de rejet, quality gate, 1 fichier par partition | UI YARN, puis résumé JSON du run |
| 5:00 à 7:30 | Personne 3 | Hive : partitions = dossiers HDFS, `EXPLAIN DEPENDENCY` avec et sans partition, Q2 (applications en erreur), Q4 (équipes) | beeline |
| 7:30 à 9:15 | Personne 3 puis 2 | HBase : get d'un incident, statut + historique de `payment-api`, recherche d'une requête par `request_id`, dépassements SLA récents | hbase shell |
| 9:15 à 10:00 | Personne 1 | Résultats clés (aucune application à l'objectif, W04 = référentiel non historisé) et limites | slide conclusion |

## Commandes de la démo

```bash
cd /opt/dora && source conf/dora.env

# --- HDFS
hdfs dfs -ls ${BASE_PATH}
hdfs dfs -ls ${BASE_PATH}/raw/application_logs/year=2026/month=01 | head -5
hdfs dfs -ls ${BASE_PATH}/processed/events | head -5
hdfs dfs -du -s -h ${BASE_PATH}/raw ${BASE_PATH}/processed/events

# --- Spark (retraitement idempotent d'un mois)
scripts/02_run_spark.sh --months 2026-02
hdfs dfs -cat $(hdfs dfs -ls -t ${BASE_PATH}/audit/run_summaries | awk 'NR==2{print $8}') | head -60

# --- Hive
beeline -u "${HIVE_JDBC}" -n ${HDFS_USER}
```

```sql
USE dora_hadoop;
SHOW PARTITIONS raw_application_logs PARTITION (year='2026', month='01');
EXPLAIN DEPENDENCY SELECT COUNT(*) FROM raw_application_logs WHERE year='2026' AND month='01' AND day='15';
EXPLAIN DEPENDENCY SELECT COUNT(*) FROM raw_application_logs WHERE event_date='2026-01-15';
SELECT check_id, status, failed_count, details FROM audit_quality_checks
 WHERE run_id = (SELECT MAX(run_id) FROM audit_runs) AND status <> 'OK';
SELECT * FROM audit_hive_checks ORDER BY check_ts DESC LIMIT 10;
-- puis Q2 et Q4 de hive/10_requetes_livrables.hql
```

```ruby
# --- HBase : hbase shell
get 'dora_hadoop:incidents', 'INC-20260214-13-payment-api-ERROR_BURST'
get 'dora_hadoop:app_status', 'payment-api', { COLUMN => ['s:event_date', 's:health', 's:server_error_rate'], VERSIONS => 7 }
get 'dora_hadoop:request_index', '61#req-20260228-00002061'
scan 'dora_hadoop:app_events', { STARTROW => 'payment-api#20260228~', STOPROW => 'payment-api#20260227', REVERSED => true, LIMIT => 5, COLUMNS => ['e:event_ts', 'e:response_time_ms', 'e:sla_ms', 'e:is_sla_breach'], FILTER => "SingleColumnValueFilter('e', 'is_sla_breach', =, 'binary:true', true, true)" }
```

## Questions probables et réponses

**Pourquoi ne pas partitionner `events` par application en plus de la date ?**
1 080 dossiers d'environ 800 lignes : problème de petits fichiers (mémoire du
NameNode, une tâche par fichier). Le tri par `app_id` dans chaque fichier
permet à Parquet de sauter les blocs des autres applications.

**Pourquoi Parquet et pas ORC ?**
Les deux sont des formats colonnes. Dans cette image Docker, Hive 4 peut
échouer à lire l'ORC écrit par Spark (incompatibilité ORC/protobuf, signalée
dans le TP 06). Parquet est lu sans problème par les deux.

**Pourquoi lire le CSV en STRING au lieu de laisser Spark typer ?**
Spark mettrait `null` sans prévenir à la place d'une valeur invalide. En lisant
en STRING, on sait si la valeur manquait (R02) ou était fausse (R03), et on
garde la valeur reçue dans les rejets.

**Que se passe-t-il si on relance le job ?**
Il supprime et réécrit les partitions des mois traités : mêmes résultats,
aucun doublon (vérifié). Les identifiants d'incident sont déterministes, donc
HBase réécrit les mêmes lignes. Seuls `audit/runs` et `audit/quality_checks`
s'enrichissent, c'est voulu (historique).

**Comment garantissez-vous que `raw` n'est pas modifiée ?**
Trois niveaux : le script de chargement refuse de recharger une zone
existante ; la zone passe en lecture seule ; le job Spark lève une erreur si
un chemin d'écriture pointe dans `raw`. Limite : dans Docker, `hadoop` est
super-utilisateur HDFS, le `chmod` ne le bloque pas.

**Pourquoi 0 rejet ? Vos règles servent-elles à quelque chose ?**
Le jeu fourni est propre. On a construit un jeu de test avec 11 lignes
piégées : chaque règle se déclenche comme prévu, et le quality gate bloque la
publication si le seuil est dépassé (`docs/04_qualite_audit.md`).

**Pourquoi un sel dans la clé de `request_index` ?**
Les `request_id` sont séquentiels : sans sel, toutes les écritures iraient
dans la même région (point chaud). Le sel (2 derniers chiffres) est calculable
à partir du `request_id`, donc on fait un `get` direct, pas un scan.

**Et si la requête cherchée n'est pas dans HBase ?**
HBase ne garde que les événements à investiguer des 7 derniers jours. Sinon on
passe par Hive : la date est dans le `request_id`, donc la requête ne lit
qu'une partition.

**Pourquoi des seuils de 25 % et 55 % ?**
Mesurés sur les données : au-delà du 99e centile de la distribution horaire
(5xx médian 7,5 %, p99 23 % ; hors SLA médian 29 %, p99 52 %). Sur des
données aléatoires, une partie des alertes reste du bruit : sur des données
réelles, on calibrerait par application.

**Quel lien avec DORA ?**
Conservation de la preuve brute, classification des incidents par sévérité,
suivi de la disponibilité contractuelle et du budget d'erreur, traçabilité de
chaque traitement, accès rapide pour l'investigation.
