"""Enrichissement des événements valides avec les référentiels.

Les 6 référentiels font quelques dizaines de lignes : ils sont diffusés
(broadcast) sur chaque exécuteur, ce qui évite de redistribuer (shuffle) les
900 000 événements pour les jointures.
"""
from pyspark.sql import functions as F

from dora_pipeline.quality import add_warning_flags

EVENT_COLUMNS = [
    # identification
    "event_id", "request_id", "trace_id", "session_id",
    # temps
    "event_ts", "event_hour",
    # application et organisation
    "app_id", "app_name", "criticality", "tier", "runtime",
    "team_id", "team_name", "team_domain",
    "service_name", "endpoint", "service_audience", "environment", "region",
    # technique
    "event_type", "dependency", "deployment_id", "build_version",
    "deploy_strategy", "deployed_at", "host", "pod_name",
    "user_type", "channel",
    # mesures
    "status_code", "status_class", "is_server_error", "is_client_error",
    "response_time_ms", "sla_ms", "latency_ratio", "is_sla_breach",
    "is_sla_breach_source", "availability_target",
    "bytes_in", "bytes_out", "retry_count",
    # métier et qualité
    "severity", "error_code", "message", "dq_warnings",
    # traçabilité
    "source_file", "run_id", "ingestion_ts",
    # partition
    "event_date",
]


def enrich_events(valid, refs, run_id):
    apps = refs["applications"].select(
        "app_id", "app_name", F.col("team_id").alias("ref_team_id"),
        "criticality", "tier", "runtime",
    )
    teams = refs["teams"].select(
        F.col("team_id").alias("ref_team_id"), "team_name",
        F.col("domain").alias("team_domain"),
    )
    services = refs["services"].select(
        "app_id", "service_name", F.col("endpoint").alias("ref_endpoint"),
        F.col("audience").alias("service_audience"),
    )
    sla = refs["sla_contracts"].select("app_id", "sla_ms", "availability_target")
    deployments = refs["deployments"].select(
        "deployment_id", F.col("build_version").alias("ref_build_version"),
        "deployed_at", F.col("strategy").alias("deploy_strategy"),
    )

    df = (
        valid
        .withColumnRenamed("is_sla_breach", "is_sla_breach_source")
        .join(F.broadcast(apps), "app_id", "left")
        .join(F.broadcast(teams), "ref_team_id", "left")
        .join(F.broadcast(services), ["app_id", "service_name"], "left")
        .join(F.broadcast(sla), "app_id", "left")
        .join(F.broadcast(deployments), "deployment_id", "left")
        .withColumn("status_class", F.concat(F.floor(F.col("status_code") / 100).cast("string"), F.lit("xx")))
        .withColumn("is_server_error", F.col("status_code") >= 500)
        .withColumn("is_client_error", F.col("status_code").between(400, 499))
        # le dépassement SLA est recalculé à partir du contrat, pas repris tel quel
        .withColumn("is_sla_breach", F.col("response_time_ms") > F.col("sla_ms"))
        .withColumn("latency_ratio", F.round(F.col("response_time_ms") / F.col("sla_ms"), 3))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("ingestion_ts", F.current_timestamp())
    )
    df = add_warning_flags(df)
    # l'équipe retenue est l'équipe propriétaire déclarée dans le référentiel
    df = df.withColumn("team_id", F.coalesce("ref_team_id", "team_id"))
    return df.select(*EVENT_COLUMNS)
