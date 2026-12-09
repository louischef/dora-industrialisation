"""Indicateurs opérationnels journaliers (par application et par équipe)."""
from pyspark.sql import functions as F


def _rate(numerator, denominator):
    return F.round(F.col(numerator) / F.col(denominator), 4)


def build_app_daily_metrics(events):
    """Une ligne par jour, application et environnement."""
    pct = F.percentile_approx("response_time_ms", F.array(F.lit(0.5), F.lit(0.95), F.lit(0.99)), 1000)
    df = (
        events
        .groupBy("event_date", "app_id", "app_name", "team_id", "criticality", "tier",
                 "environment", "sla_ms", "availability_target")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_client_error").cast("int")).alias("client_error_count"),
            F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
            pct.alias("_pct"),
            F.max("response_time_ms").alias("max_response_time_ms"),
            F.sum("retry_count").alias("retry_total"),
            F.sum("bytes_in").alias("bytes_in_total"),
            F.sum("bytes_out").alias("bytes_out_total"),
            F.countDistinct("build_version").alias("build_version_count"),
            F.sum(F.when(F.col("dq_warnings") != "", 1).otherwise(0)).alias("dq_warning_event_count"),
        )
        .withColumn("p50_response_time_ms", F.col("_pct")[0])
        .withColumn("p95_response_time_ms", F.col("_pct")[1])
        .withColumn("p99_response_time_ms", F.col("_pct")[2])
        .drop("_pct")
        .withColumn("server_error_rate", _rate("server_error_count", "event_count"))
        .withColumn("sla_breach_rate", _rate("sla_breach_count", "event_count"))
        # disponibilité = part des requêtes sans erreur serveur (5xx)
        .withColumn("availability_pct", F.round(100 * (1 - F.col("server_error_count") / F.col("event_count")), 3))
        .withColumn("availability_target_met", F.col("availability_pct") >= F.col("availability_target"))
        # consommation du budget d'erreur : 1.0 = budget du jour entièrement consommé
        .withColumn(
            "error_budget_burn",
            F.round((F.col("server_error_count") / F.col("event_count"))
                    / ((100 - F.col("availability_target")) / 100), 2),
        )
        .withColumn("event_date", F.date_format("event_date", "yyyy-MM-dd"))
        .withColumn("event_month", F.substring("event_date", 1, 7))
    )
    return df


def build_team_daily_metrics(events, team_budgets):
    """Une ligne par jour et par équipe, avec mise en regard du budget de run."""
    prod = F.col("environment") == "prod"
    df = (
        events
        .groupBy("event_date", "team_id", "team_name", "team_domain")
        .agg(
            F.countDistinct("app_id").alias("app_count"),
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.95, 1000).alias("p95_response_time_ms"),
            F.sum(prod.cast("int")).alias("prod_event_count"),
            F.sum((prod & F.col("is_server_error")).cast("int")).alias("prod_server_error_count"),
            F.sum((prod & F.col("is_sla_breach")).cast("int")).alias("prod_sla_breach_count"),
        )
        .withColumn("server_error_rate", _rate("server_error_count", "event_count"))
        .withColumn("sla_breach_rate", _rate("sla_breach_count", "event_count"))
        .withColumn("prod_server_error_rate", _rate("prod_server_error_count", "prod_event_count"))
        .withColumn("prod_sla_breach_rate", _rate("prod_sla_breach_count", "prod_event_count"))
        .withColumn("prod_availability_pct",
                    F.round(100 * (1 - F.col("prod_server_error_count") / F.col("prod_event_count")), 3))
        .withColumn("budget_year", F.year("event_date"))
    )
    budgets = team_budgets.select(
        "team_id", "budget_year", "currency", "annual_budget", "cloud_budget",
        "run_budget", "compliance_budget", "run_budget_ratio",
    )
    df = (
        df.join(F.broadcast(budgets), ["team_id", "budget_year"], "left")
        .withColumn("budget_available", F.col("annual_budget").isNotNull())
        .withColumn("daily_run_budget", F.round(F.col("run_budget") / 365, 2))
        # coût de run ramené à 1 000 événements traités : indicateur d'efficience
        .withColumn("run_cost_per_1k_events",
                    F.round(F.col("daily_run_budget") / (F.col("event_count") / 1000), 2))
        .withColumn("event_date", F.date_format("event_date", "yyyy-MM-dd"))
        .withColumn("event_month", F.substring("event_date", 1, 7))
    )
    return df
