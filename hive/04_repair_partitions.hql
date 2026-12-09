-- Découverte des partitions présentes dans HDFS (dossiers cle=valeur).
-- À relancer après chaque exécution Spark qui crée de nouvelles partitions.
-- Hive 4 : MSCK REPAIR ... SYNC PARTITIONS ajoute les nouvelles partitions
-- ET retire celles dont le dossier a disparu.
USE ${hivevar:DB};

MSCK REPAIR TABLE raw_application_logs SYNC PARTITIONS;
MSCK REPAIR TABLE events SYNC PARTITIONS;
MSCK REPAIR TABLE app_daily_metrics SYNC PARTITIONS;
MSCK REPAIR TABLE team_daily_metrics SYNC PARTITIONS;
MSCK REPAIR TABLE incidents SYNC PARTITIONS;
MSCK REPAIR TABLE audit_rejected_events SYNC PARTITIONS;
MSCK REPAIR TABLE audit_hive_checks SYNC PARTITIONS;

SHOW PARTITIONS raw_application_logs;
SHOW PARTITIONS events;
SHOW PARTITIONS app_daily_metrics;
