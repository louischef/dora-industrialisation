-- =====================================================================
-- Zone PROCESSED : tables externes Parquet écrites par Spark.
-- Hive lit les colonnes Parquet par NOM : l'ordre des colonnes n'a pas
-- d'importance, mais les noms et types doivent correspondre.
-- =====================================================================
USE ${hivevar:DB};

DROP TABLE IF EXISTS events;
CREATE EXTERNAL TABLE events (
  event_id STRING, request_id STRING, trace_id STRING, session_id STRING,
  event_ts TIMESTAMP, event_hour INT,
  app_id STRING, app_name STRING, criticality STRING, tier STRING, runtime STRING,
  team_id STRING, team_name STRING, team_domain STRING,
  service_name STRING, endpoint STRING, service_audience STRING,
  environment STRING, region STRING,
  event_type STRING, dependency STRING, deployment_id STRING, build_version STRING,
  deploy_strategy STRING, deployed_at TIMESTAMP, host STRING, pod_name STRING,
  user_type STRING, channel STRING,
  status_code INT, status_class STRING, is_server_error BOOLEAN, is_client_error BOOLEAN,
  response_time_ms INT, sla_ms INT, latency_ratio DOUBLE, is_sla_breach BOOLEAN,
  is_sla_breach_source BOOLEAN, availability_target DOUBLE,
  bytes_in BIGINT, bytes_out BIGINT, retry_count INT,
  severity STRING, error_code STRING, message STRING, dq_warnings STRING,
  source_file STRING, run_id STRING, ingestion_ts TIMESTAMP
)
COMMENT 'Événements validés, typés et enrichis (1 fichier Parquet par jour)'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:BASE}/processed/events';

DROP TABLE IF EXISTS app_daily_metrics;
CREATE EXTERNAL TABLE app_daily_metrics (
  event_date STRING, app_id STRING, app_name STRING, team_id STRING,
  criticality STRING, tier STRING, environment STRING,
  sla_ms INT, availability_target DOUBLE,
  event_count BIGINT, server_error_count BIGINT, client_error_count BIGINT,
  sla_breach_count BIGINT, avg_response_time_ms DOUBLE, max_response_time_ms INT,
  retry_total BIGINT, bytes_in_total BIGINT, bytes_out_total BIGINT,
  build_version_count BIGINT, dq_warning_event_count BIGINT,
  p50_response_time_ms INT, p95_response_time_ms INT, p99_response_time_ms INT,
  server_error_rate DOUBLE, sla_breach_rate DOUBLE, availability_pct DOUBLE,
  availability_target_met BOOLEAN, error_budget_burn DOUBLE
)
COMMENT 'Indicateurs par jour, application et environnement'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:BASE}/processed/app_daily_metrics';

DROP TABLE IF EXISTS team_daily_metrics;
CREATE EXTERNAL TABLE team_daily_metrics (
  team_id STRING, budget_year INT, event_date STRING, team_name STRING,
  team_domain STRING, app_count BIGINT, event_count BIGINT,
  server_error_count BIGINT, sla_breach_count BIGINT,
  avg_response_time_ms DOUBLE, p95_response_time_ms INT,
  prod_event_count BIGINT, prod_server_error_count BIGINT, prod_sla_breach_count BIGINT,
  server_error_rate DOUBLE, sla_breach_rate DOUBLE,
  prod_server_error_rate DOUBLE, prod_sla_breach_rate DOUBLE, prod_availability_pct DOUBLE,
  currency STRING, annual_budget BIGINT, cloud_budget BIGINT, run_budget BIGINT,
  compliance_budget BIGINT, run_budget_ratio DOUBLE, budget_available BOOLEAN,
  daily_run_budget DOUBLE, run_cost_per_1k_events DOUBLE
)
COMMENT 'Indicateurs par jour et par équipe, avec budget de run'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:BASE}/processed/team_daily_metrics';

DROP TABLE IF EXISTS incidents;
CREATE EXTERNAL TABLE incidents (
  incident_id STRING, incident_type STRING, severity STRING,
  window_start TIMESTAMP, window_end TIMESTAMP,
  app_id STRING, team_id STRING, criticality STRING, dependency STRING,
  affected_apps STRING, event_count BIGINT, impacted_event_count BIGINT,
  metric_value DOUBLE, threshold DOUBLE, sample_request_ids STRING,
  events_hdfs_path STRING, detection_rule STRING, status STRING,
  run_id STRING, detected_at TIMESTAMP, event_date STRING
)
COMMENT 'Incidents détectés par Spark (fenêtres d une heure, prod)'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:BASE}/processed/incidents';
