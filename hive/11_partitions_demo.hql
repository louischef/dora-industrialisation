-- =====================================================================
-- Démonstration : requête filtrée par partition vs requête non filtrée.
-- Variables : --hivevar DB=dora_hadoop --hivevar DAY=2026-01-15 --hivevar Y=2026 --hivevar M=01 --hivevar D=15
--
-- EXPLAIN DEPENDENCY liste les partitions (donc les dossiers HDFS) que Hive
-- va réellement lire, sans exécuter la requête.
-- =====================================================================
USE ${hivevar:DB};
-- Docker : la jointure en mémoire (map join) échoue faute de RAM
-- (MapredLocalTask, code 1). On force une jointure classique.
SET hive.auto.convert.join=false;
-- empêche Hive de répondre à COUNT(*) depuis les statistiques du métastore
SET hive.compute.query.using.stats=false;

-- (A) Filtre sur les colonnes de partition : 1 seul dossier lu
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs
WHERE year = '${hivevar:Y}'
  AND month = '${hivevar:M}'
  AND day = '${hivevar:D}';

-- (B) Même jour, mais filtre sur une colonne ordinaire (event_date est
--     DANS le fichier) : Hive doit lire les 90 dossiers pour filtrer
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs
WHERE event_date = '${hivevar:DAY}';

-- Exécution réelle des deux requêtes : même résultat, temps très différent
-- (regarder "Time taken" et le nombre de mappers dans les logs beeline)
-- event_hour IS NOT NULL écarte la ligne d'en-tête (comptée par Hive ici)
SELECT COUNT(*) AS events_partition_filter FROM raw_application_logs
WHERE event_hour IS NOT NULL
  AND year = '${hivevar:Y}'
  AND month = '${hivevar:M}'
  AND day = '${hivevar:D}';

SELECT COUNT(*) AS events_full_scan FROM raw_application_logs
WHERE event_hour IS NOT NULL
  AND event_date = '${hivevar:DAY}';

-- (C) Même comparaison sur la zone processed (Parquet partitionné par event_date)
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events WHERE event_date = '${hivevar:DAY}';

EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events WHERE to_date(event_ts) = '${hivevar:DAY}';

-- (D) Preuve que les partitions Hive pointent sur les dossiers HDFS
SHOW PARTITIONS raw_application_logs PARTITION (year='${hivevar:Y}', month='${hivevar:M}');
DESCRIBE FORMATTED raw_application_logs
  PARTITION (year = '${hivevar:Y}', month = '${hivevar:M}', day = '${hivevar:D}');
DESCRIBE FORMATTED events PARTITION (event_date = '${hivevar:DAY}');
