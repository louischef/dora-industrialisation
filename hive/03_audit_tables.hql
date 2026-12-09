-- =====================================================================
-- Zone AUDIT : rejets, contrôles qualité, journal des exécutions.
-- =====================================================================
USE ${hivevar:DB};

DROP TABLE IF EXISTS audit_rejected_events;
CREATE EXTERNAL TABLE audit_rejected_events (
  event_id STRING, event_ts STRING, event_date STRING, event_hour STRING,
  app_id STRING, team_id STRING, service_name STRING, environment STRING,
  region STRING, endpoint STRING, event_type STRING, severity STRING,
  status_code STRING, response_time_ms STRING, bytes_in STRING, bytes_out STRING,
  request_id STRING, trace_id STRING, session_id STRING, user_type STRING,
  channel STRING, dependency STRING, deployment_id STRING, build_version STRING,
  host STRING, pod_name STRING, retry_count STRING, error_code STRING,
  is_sla_breach STRING, message STRING,
  raw_line STRING, reject_reasons STRING, first_reject_rule STRING,
  source_file STRING, source_date STRING, run_id STRING, rejected_at TIMESTAMP
)
COMMENT 'Lignes rejetées avec leurs valeurs brutes et les règles violées'
PARTITIONED BY (source_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:BASE}/audit/rejected_events';

DROP TABLE IF EXISTS audit_quality_checks;
CREATE EXTERNAL TABLE audit_quality_checks (
  run_id STRING, check_id STRING, check_type STRING, description STRING,
  failed_count BIGINT, checked_count BIGINT, failed_ratio DOUBLE,
  threshold STRING, status STRING, details STRING, checked_at STRING
)
COMMENT 'Résultat de chaque contrôle qualité, pour chaque run'
STORED AS PARQUET
LOCATION '${hivevar:BASE}/audit/quality_checks';

DROP TABLE IF EXISTS audit_runs;
CREATE EXTERNAL TABLE audit_runs (
  run_id STRING, status STRING, started_at STRING, ended_at STRING,
  duration_s DOUBLE, spark_app_id STRING, base_path STRING, months STRING,
  partitions_read BIGINT, input_events BIGINT, valid_events BIGINT,
  rejected_events BIGINT, reject_ratio DOUBLE, warning_events BIGINT,
  incidents BIGINT, summary_path STRING
)
COMMENT 'Journal des exécutions du pipeline Spark'
STORED AS PARQUET
LOCATION '${hivevar:BASE}/audit/runs';

DROP TABLE IF EXISTS audit_hive_checks;
CREATE EXTERNAL TABLE audit_hive_checks (
  check_ts STRING, check_name STRING, target STRING,
  expected_count BIGINT, observed_count BIGINT, status STRING, check_comment STRING
)
COMMENT 'Contrôles shell : chargement HDFS, partitions Hive vs dossiers HDFS, comptes HBase'
PARTITIONED BY (check_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/audit/hive_checks';
