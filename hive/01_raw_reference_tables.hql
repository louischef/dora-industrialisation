-- =====================================================================
-- Zone RAW et REFERENCE : tables EXTERNES posées sur les CSV fournis.
-- DROP d'une table externe = suppression des métadonnées seulement,
-- les fichiers HDFS ne sont jamais supprimés (la zone raw reste intacte).
-- event_ts et event_date restent en STRING : la zone raw expose la donnée
-- telle que reçue, le typage strict est fait par Spark (zone processed).
-- =====================================================================
USE ${hivevar:DB};

DROP TABLE IF EXISTS raw_application_logs;
CREATE EXTERNAL TABLE raw_application_logs (
  event_id STRING, event_ts STRING, event_date STRING, event_hour INT,
  app_id STRING, team_id STRING, service_name STRING, environment STRING,
  region STRING, endpoint STRING, event_type STRING, severity STRING,
  status_code INT, response_time_ms INT, bytes_in BIGINT, bytes_out BIGINT,
  request_id STRING, trace_id STRING, session_id STRING, user_type STRING,
  channel STRING, dependency STRING, deployment_id STRING, build_version STRING,
  host STRING, pod_name STRING, retry_count INT, error_code STRING,
  is_sla_breach BOOLEAN, message STRING
)
COMMENT 'Logs applicatifs bruts (CSV), partitionnés comme les dossiers HDFS'
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_applications;
CREATE EXTERNAL TABLE ref_applications (
  app_id STRING, app_name STRING, team_id STRING, criticality STRING,
  runtime STRING, tier STRING, primary_region STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/reference/applications'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_teams;
CREATE EXTERNAL TABLE ref_teams (
  team_id STRING, team_name STRING, domain STRING, location STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/reference/teams'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_team_budgets;
CREATE EXTERNAL TABLE ref_team_budgets (
  team_id STRING, budget_year INT, currency STRING, annual_budget BIGINT,
  cloud_budget BIGINT, run_budget BIGINT, compliance_budget BIGINT,
  run_budget_ratio DOUBLE, budget_domain STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_services;
CREATE EXTERNAL TABLE ref_services (
  service_name STRING, app_id STRING, endpoint STRING, audience STRING,
  criticality STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/reference/services'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_sla_contracts;
CREATE EXTERNAL TABLE ref_sla_contracts (
  app_id STRING, sla_ms INT, availability_target DOUBLE, rto_minutes INT,
  rpo_minutes INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS ref_deployments;
CREATE EXTERNAL TABLE ref_deployments (
  deployment_id STRING, app_id STRING, build_version STRING,
  deployed_at STRING, strategy STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '${hivevar:BASE}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count'='1');
