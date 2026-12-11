# Résultats

| Fichier | Origine |
|---|---|
| `local_run_summary_full.json` | résumé d'exécution du job Spark sur les 900 000 événements, exécuté en local (Spark 3.5.8, `local[2]`, 1 Go). Chemins réécrits en `/user/hadoop/datalake`. |
| `local_test_rejects_summary.json` | run sur le jeu de test avec lignes piégées (`spark/tests/make_test_datalake.py`) : 10 rejets attendus et obtenus |
| `local_validation_hql.txt` | exécution de tous les scripts `hive/*.hql` avec Spark SQL en mode Hive (`spark/tests/validate_hql_with_spark.py`) |

Après `scripts/run_all.sh` dans le conteneur, ce dossier reçoit aussi :

| Fichier | Contenu |
|---|---|
| `last_run_summary.json` | résumé du dernier run Spark sur HDFS |
| `hive_requetes_livrables.txt` | sortie des requêtes livrées |
| `hive_partitions_demo.txt` | `EXPLAIN DEPENDENCY` et temps avec et sans filtre de partition |
| `hbase_requetes_demo.txt` | sortie des accès HBase |

Récupération depuis l'hôte : `docker cp tp-hadoop:/opt/dora/results ./results`

Run sur la gateway du cluster : mêmes fichiers, rapatriés dans `results/gateway/`
par `scripts/host_fetch_from_gateway.ps1` (ou `.sh`), avec les logs
(`results/gateway/logs/`) si `-WithLogs` / `--with-logs`.
