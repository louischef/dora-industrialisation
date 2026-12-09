-- =====================================================================
-- Requêtes livrées (énoncé, attendus Hive).
-- Variables : --hivevar DB=dora_hadoop --hivevar MONTH=2026-01 --hivevar DAY=2026-01-15 --hivevar Y=2026 --hivevar M=01 --hivevar D=15
-- Les tables agrégées (app_daily_metrics, team_daily_metrics) sont petites :
-- on les privilégie pour l'analyse, la table events sert au détail.
-- =====================================================================
USE ${hivevar:DB};
-- Docker : la jointure en mémoire (map join) échoue faute de RAM
-- (MapredLocalTask, code 1). On force une jointure classique.
SET hive.auto.convert.join=false;

-- ---------------------------------------------------------------------
-- Q1. Volume d'événements par jour
-- ---------------------------------------------------------------------
-- Q1a : depuis les agrégats (lecture de 3 petits fichiers Parquet)
SELECT event_date,
       SUM(event_count)                                   AS events,
       SUM(CASE WHEN environment = 'prod' THEN event_count ELSE 0 END) AS events_prod,
       SUM(server_error_count)                            AS server_errors
FROM app_daily_metrics
WHERE event_month = '${hivevar:MONTH}'
GROUP BY event_date
ORDER BY event_date;

-- Q1b : contrôle de cohérence raw / processed pour un jour
--       (les deux comptes doivent être égaux s'il n'y a pas de rejet)
--       event_hour IS NOT NULL : écarte la ligne d'en-tête du CSV, que Hive
--       compte malgré skip.header.line.count dans cette configuration
--       (constaté dans le conteneur : 10 001 au lieu de 10 000)
SELECT 'raw' AS zone, COUNT(*) AS events
FROM raw_application_logs
WHERE event_hour IS NOT NULL
  AND year = '${hivevar:Y}'
  AND month = '${hivevar:M}'
  AND day = '${hivevar:D}'
UNION ALL
SELECT 'processed' AS zone, COUNT(*) AS events
FROM events
WHERE event_date = '${hivevar:DAY}';

-- ---------------------------------------------------------------------
-- Q2. Applications les plus en erreur (production, sur le mois)
-- ---------------------------------------------------------------------
SELECT app_id, team_id, criticality,
       SUM(event_count)                                     AS events,
       SUM(server_error_count)                              AS server_errors,
       ROUND(SUM(server_error_count) / SUM(event_count), 4) AS server_error_rate,
       SUM(client_error_count)                              AS client_errors,
       ROUND(100 - 100 * SUM(server_error_count) / SUM(event_count), 3) AS availability_pct,
       MAX(availability_target)                             AS availability_target
FROM app_daily_metrics
WHERE event_month = '${hivevar:MONTH}'
  AND environment = 'prod'
GROUP BY app_id, team_id, criticality
ORDER BY server_error_rate DESC
LIMIT 12;

-- Q2b : répartition des codes d'erreur d'un jour (détail, table events)
SELECT app_id, status_code, COALESCE(error_code, '(vide)') AS error_code, COUNT(*) AS nb
FROM events
WHERE event_date = '${hivevar:DAY}'
  AND environment = 'prod'
  AND status_code >= 500
GROUP BY app_id, status_code, COALESCE(error_code, '(vide)')
ORDER BY nb DESC
LIMIT 20;

-- ---------------------------------------------------------------------
-- Q3. Dépassements de SLA
-- ---------------------------------------------------------------------
-- Q3a : taux de dépassement et latence par application (prod, mois)
SELECT app_id, criticality, MAX(sla_ms) AS sla_ms,
       SUM(sla_breach_count)                                AS sla_breaches,
       ROUND(SUM(sla_breach_count) / SUM(event_count), 4)   AS sla_breach_rate,
       ROUND(AVG(p95_response_time_ms), 0)                  AS avg_daily_p95_ms,
       SUM(CASE WHEN availability_target_met THEN 0 ELSE 1 END) AS days_below_availability_target
FROM app_daily_metrics
WHERE event_month = '${hivevar:MONTH}'
  AND environment = 'prod'
GROUP BY app_id, criticality
ORDER BY sla_breach_rate DESC;

-- Q3b : heures de dégradation SLA détectées (incidents SLA_DEGRADATION)
SELECT incident_id, app_id, severity, window_start, impacted_event_count,
       event_count, metric_value AS breach_rate, sample_request_ids
FROM incidents
WHERE event_month = '${hivevar:MONTH}'
  AND incident_type = 'SLA_DEGRADATION'
ORDER BY metric_value DESC
LIMIT 10;

-- Q3c : pires dépassements individuels d'une journée (détail)
SELECT app_id, request_id, event_ts, response_time_ms, sla_ms, latency_ratio, status_code
FROM events
WHERE event_date = '${hivevar:DAY}'
  AND environment = 'prod'
  AND is_sla_breach = true
ORDER BY latency_ratio DESC
LIMIT 10;

-- ---------------------------------------------------------------------
-- Q4. Indicateurs par équipe (mois), avec budget de run
-- ---------------------------------------------------------------------
SELECT team_id, MAX(team_name) AS team_name, MAX(app_count) AS apps,
       SUM(event_count)                                           AS events,
       ROUND(SUM(prod_server_error_count) / SUM(prod_event_count), 4) AS prod_server_error_rate,
       ROUND(SUM(prod_sla_breach_count) / SUM(prod_event_count), 4)   AS prod_sla_breach_rate,
       ROUND(AVG(p95_response_time_ms), 0)                         AS avg_daily_p95_ms,
       MAX(run_budget)                                             AS run_budget_annuel,
       ROUND(SUM(daily_run_budget), 0)                             AS run_budget_periode,
       ROUND(SUM(daily_run_budget) / (SUM(event_count) / 1000), 2) AS run_cost_per_1k_events,
       SUM(CASE WHEN budget_available THEN 0 ELSE 1 END)           AS days_without_budget
FROM team_daily_metrics
WHERE event_month = '${hivevar:MONTH}'
GROUP BY team_id
ORDER BY prod_server_error_rate DESC;

-- Q4b : incidents par équipe et par type sur l'ensemble de la période
SELECT COALESCE(team_id, '(transverse)') AS team_id, incident_type, severity, COUNT(*) AS incidents
FROM incidents
GROUP BY COALESCE(team_id, '(transverse)'), incident_type, severity
ORDER BY team_id, incident_type, severity;

-- ---------------------------------------------------------------------
-- Q5. Déploiements : taux d'erreur par stratégie et par version (prod, jour)
-- ---------------------------------------------------------------------
SELECT app_id, deploy_strategy, build_version,
       COUNT(*) AS events,
       ROUND(AVG(CASE WHEN is_server_error THEN 1 ELSE 0 END), 4) AS server_error_rate
FROM events
WHERE event_date = '${hivevar:DAY}'
  AND environment = 'prod'
GROUP BY app_id, deploy_strategy, build_version
ORDER BY server_error_rate DESC
LIMIT 15;

-- ---------------------------------------------------------------------
-- Q6. Audit : dernier run et contrôles en anomalie
-- ---------------------------------------------------------------------
SELECT run_id, status, started_at, duration_s, input_events, valid_events,
       rejected_events, warning_events, incidents, summary_path
FROM audit_runs
ORDER BY started_at DESC
LIMIT 5;

SELECT q.check_id, q.check_type, q.status, q.failed_count, q.checked_count,
       q.failed_ratio, q.details
FROM audit_quality_checks q
JOIN (SELECT MAX(run_id) AS run_id FROM audit_runs) r ON q.run_id = r.run_id
WHERE q.status <> 'OK'
ORDER BY q.check_id;
