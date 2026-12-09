"""Détection d'incidents à investiguer (fenêtres d'une heure, production uniquement).

Trois détecteurs, calibrés sur la distribution observée des données
(cf. docs/04_qualite_audit.md) :

  ERROR_BURST        taux de 5xx d'une application sur 1 h >= seuil (défaut 25 %)
  SLA_DEGRADATION    part des requêtes hors SLA sur 1 h >= seuil (défaut 55 %)
  DEPENDENCY_OUTAGE  nb d'erreurs DEPENDENCY_DOWN d'une dépendance sur 1 h >= seuil

L'identifiant d'incident est déterministe (date-heure + périmètre + type) :
relancer le job produit les mêmes identifiants, ce qui rend la table HBase
idempotente (un put écrase la même ligne au lieu de créer un doublon).
"""
from pyspark.sql import functions as F

SAMPLE_SIZE = 5


def _samples(condition):
    ids = F.collect_list(F.when(condition, F.col("request_id")))
    return F.concat_ws(",", F.slice(F.sort_array(ids), 1, SAMPLE_SIZE))


def _finalize(df, incident_type, scope_col, config, run_id, rule_text):
    return (
        df
        .withColumn("incident_type", F.lit(incident_type))
        .withColumn(
            "incident_id",
            F.concat_ws("-", F.lit("INC"), F.date_format("window_start", "yyyyMMdd-HH"),
                        F.col(scope_col), F.lit(incident_type)),
        )
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 HOUR"))
        .withColumn("events_hdfs_path",
                    F.concat(F.lit(config.processed("events") + "/event_date="), F.col("event_date")))
        .withColumn("detection_rule", F.lit(rule_text))
        .withColumn("status", F.lit("OPEN"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("detected_at", F.current_timestamp())
    )


INCIDENT_COLUMNS = [
    "incident_id", "incident_type", "severity", "window_start", "window_end",
    "app_id", "team_id", "criticality", "dependency", "affected_apps",
    "event_count", "impacted_event_count", "metric_value", "threshold",
    "sample_request_ids", "events_hdfs_path", "detection_rule", "status",
    "run_id", "detected_at", "event_date", "event_month",
]


def detect_incidents(events, config, run_id):
    t = config.thresholds
    prod = (
        events.filter(F.col("environment") == "prod")
        .withColumn("window_start", F.date_trunc("hour", "event_ts"))
        .withColumn("event_date", F.date_format("event_date", "yyyy-MM-dd"))
    )

    hourly = (
        prod.groupBy("event_date", "window_start", "app_id", "team_id", "criticality")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_errors"),
            F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breaches"),
            _samples(F.col("is_server_error")).alias("error_samples"),
            _samples(F.col("is_sla_breach")).alias("sla_samples"),
        )
        .filter(F.col("event_count") >= t.min_events_per_window)
        .withColumn("error_rate", F.col("server_errors") / F.col("event_count"))
        .withColumn("breach_rate", F.col("sla_breaches") / F.col("event_count"))
    )

    error_burst = _finalize(
        hourly.filter(F.col("error_rate") >= t.error_burst_rate)
        .withColumn(
            "severity",
            F.when((F.col("criticality") == "critical") | (F.col("error_rate") >= t.error_burst_critical_rate),
                   "CRITICAL").otherwise("MAJOR"),
        )
        .withColumn("impacted_event_count", F.col("server_errors"))
        .withColumn("metric_value", F.round("error_rate", 4))
        .withColumn("threshold", F.lit(t.error_burst_rate))
        .withColumn("sample_request_ids", F.col("error_samples")),
        "ERROR_BURST", "app_id", config, run_id,
        f"taux 5xx >= {t.error_burst_rate} sur 1h, prod, >= {t.min_events_per_window} evenements",
    )

    sla_degradation = _finalize(
        hourly.filter(F.col("breach_rate") >= t.sla_degradation_rate)
        .withColumn("severity", F.when(F.col("criticality") == "critical", "MAJOR").otherwise("MINOR"))
        .withColumn("impacted_event_count", F.col("sla_breaches"))
        .withColumn("metric_value", F.round("breach_rate", 4))
        .withColumn("threshold", F.lit(t.sla_degradation_rate))
        .withColumn("sample_request_ids", F.col("sla_samples")),
        "SLA_DEGRADATION", "app_id", config, run_id,
        f"part hors SLA >= {t.sla_degradation_rate} sur 1h, prod, >= {t.min_events_per_window} evenements",
    )

    dependency = _finalize(
        prod.filter(F.col("error_code") == "DEPENDENCY_DOWN")
        .groupBy("event_date", "window_start", "dependency")
        .agg(
            F.count("*").alias("impacted_event_count"),
            F.concat_ws(",", F.sort_array(F.collect_set("app_id"))).alias("affected_apps"),
            _samples(F.lit(True)).alias("sample_request_ids"),
        )
        .filter(F.col("impacted_event_count") >= t.dependency_outage_count)
        .withColumn("dep_scope", F.concat(F.lit("dep_"), F.col("dependency")))
        .withColumn("severity", F.lit("MAJOR"))
        .withColumn("event_count", F.col("impacted_event_count"))
        .withColumn("metric_value", F.col("impacted_event_count").cast("double"))
        .withColumn("threshold", F.lit(float(t.dependency_outage_count))),
        "DEPENDENCY_OUTAGE", "dep_scope", config, run_id,
        f">= {t.dependency_outage_count} erreurs DEPENDENCY_DOWN sur 1h pour une dependance, prod",
    )

    def conform(df):
        for col_name, default in [("dependency", None), ("affected_apps", None),
                                  ("app_id", "multi"), ("team_id", None), ("criticality", None)]:
            if col_name not in df.columns:
                df = df.withColumn(col_name, F.lit(default).cast("string"))
        return (
            df.withColumn("event_count", F.col("event_count").cast("long"))
            .withColumn("impacted_event_count", F.col("impacted_event_count").cast("long"))
            .withColumn("metric_value", F.col("metric_value").cast("double"))
            .withColumn("threshold", F.col("threshold").cast("double"))
            .withColumn("event_month", F.substring("event_date", 1, 7))
            .select(*INCIDENT_COLUMNS)
        )

    return conform(error_burst).unionByName(conform(sla_degradation)).unionByName(conform(dependency))
