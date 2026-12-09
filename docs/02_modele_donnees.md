# 2. Modèle de données

## Logs bruts : typage et champs obligatoires

Spark lit le CSV **en chaînes de caractères**, puis convertit chaque colonne
explicitement (`quality.cast_logs`). Lire directement en types aurait
transformé une valeur invalide en `null` sans laisser de trace : on n'aurait
plus su si la valeur manquait ou si elle était fausse.

| Colonne | Type cible | Obligatoire | Contrôle de domaine |
|---|---|---|---|
| `event_id` | STRING | oui | unicité (R07) |
| `event_ts` | TIMESTAMP (`yyyy-MM-dd'T'HH:mm:ss`, UTC) | oui | cohérent avec `event_date` (R06) |
| `event_date` | DATE | oui | égale à la date du dossier `day=` (R06) |
| `event_hour` | INT | non | 0 à 23 |
| `app_id` | STRING | oui | présent dans `applications` (R05) |
| `team_id`, `service_name`, `endpoint`, `deployment_id`, `build_version` | STRING | non | cohérence avec les référentiels (alertes W01 à W07) |
| `environment` | STRING | oui | prod, preprod, staging, dev |
| `severity` | STRING | oui | INFO, WARN, ERROR |
| `status_code` | INT | oui | 100 à 599 |
| `response_time_ms` | INT | oui | 0 à 600 000 |
| `bytes_in`, `bytes_out` | BIGINT | non | positif |
| `retry_count` | INT | non | 0 à 10 |
| `is_sla_breach` | BOOLEAN | non | recalculé et comparé (W06) |
| `request_id` | STRING | oui | |
| autres (`trace_id`, `session_id`, `host`, `pod_name`, `region`...) | STRING | non | |

Pourquoi ces champs sont obligatoires : sans eux on ne peut ni dater
l'événement, ni le rattacher à une application, ni calculer disponibilité et
SLA, ni le retrouver (`request_id`).

## Zone processed

### `events` (partition `event_date`)

Une ligne par événement valide. Colonnes ajoutées par l'enrichissement :

| Groupe | Colonnes | Origine |
|---|---|---|
| application | `app_name`, `criticality`, `tier`, `runtime` | `applications` |
| équipe | `team_id` (équipe propriétaire), `team_name`, `team_domain` | `applications` + `teams` |
| service | `service_audience` | `services` |
| contrat | `sla_ms`, `availability_target` | `sla_contracts` |
| déploiement | `deploy_strategy`, `deployed_at` | `deployments` |
| calculées | `status_class` (2xx/4xx/5xx), `is_server_error`, `is_client_error`, `is_sla_breach` (recalculé = `response_time_ms > sla_ms`), `is_sla_breach_source` (valeur reçue), `latency_ratio` | Spark |
| qualité | `dq_warnings` (liste des alertes, vide si aucune) | Spark |
| traçabilité | `source_file`, `run_id`, `ingestion_ts` | Spark |

### `app_daily_metrics` (partition `event_month`)

Clé : `event_date`, `app_id`, `environment`. Mesures : volumes, erreurs 5xx et
4xx, dépassements SLA, latence moyenne, p50/p95/p99, max, retries, octets,
nombre de versions déployées vues, et :

- `availability_pct` = 100 × (1 − 5xx / total) ;
- `availability_target_met` = disponibilité ≥ objectif du contrat ;
- `error_budget_burn` = taux de 5xx / (1 − objectif). 1,0 signifie que le
  budget d'erreur du jour est entièrement consommé.

### `team_daily_metrics` (partition `event_month`)

Clé : `event_date`, `team_id`. Mesures globales et production, plus le budget
de l'année de l'événement : `run_budget`, `daily_run_budget` (run / 365),
`run_cost_per_1k_events`, `budget_available` (faux pour décembre 2025 : le
référentiel ne contient que 2026).

### `incidents` (partition `event_month`)

| Colonne | Sens |
|---|---|
| `incident_id` | `INC-<yyyyMMdd>-<HH>-<périmètre>-<type>`, déterministe |
| `incident_type` | ERROR_BURST, SLA_DEGRADATION, DEPENDENCY_OUTAGE |
| `severity` | CRITICAL, MAJOR, MINOR |
| `window_start`, `window_end` | fenêtre d'une heure (UTC) |
| `app_id` / `dependency`, `affected_apps` | périmètre (`multi` pour une dépendance partagée) |
| `event_count`, `impacted_event_count`, `metric_value`, `threshold` | mesure qui a déclenché la détection |
| `sample_request_ids` | 5 `request_id` concernés, pour l'investigation |
| `events_hdfs_path` | dossier HDFS des événements détaillés |
| `detection_rule`, `run_id`, `detected_at` | traçabilité |

## Tables Hive (base `dora_<compte>`)

Toutes les tables sont **externes** : un `DROP TABLE` ne supprime que les
métadonnées, jamais les fichiers.

| Table | Zone | Format | Partitions |
|---|---|---|---|
| `raw_application_logs` | raw | CSV (en-tête ignoré) | `year`, `month`, `day` |
| `ref_applications`, `ref_teams`, `ref_team_budgets`, `ref_services`, `ref_sla_contracts`, `ref_deployments` | reference | CSV | aucune |
| `events` | processed | Parquet | `event_date` |
| `app_daily_metrics`, `team_daily_metrics`, `incidents` | processed | Parquet | `event_month` |
| `audit_rejected_events` | audit | Parquet | `source_month` |
| `audit_quality_checks`, `audit_runs` | audit | Parquet | aucune |
| `audit_hive_checks` | audit | CSV | `check_date` |

Dans `raw_application_logs`, `event_ts` et `event_date` restent en STRING : la
zone brute expose la donnée telle que reçue, le typage strict appartient à la
zone processed.

## Modèle HBase

Voir [05_hbase.md](05_hbase.md).
