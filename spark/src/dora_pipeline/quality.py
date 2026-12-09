"""Typage explicite, règles de rejet (bloquantes) et alertes qualité (non bloquantes).

Règles de REJET : la ligne ne va pas dans processed, elle va dans
audit/rejected_events avec ses valeurs brutes et la liste des règles violées.

  R01_MALFORMED_ROW       ligne CSV illisible (nombre de colonnes incorrect...)
  R02_MISSING:<col>       champ obligatoire absent
  R03_BAD_TYPE:<col>      valeur présente mais non convertible dans le type cible
  R04_OUT_OF_DOMAIN:<col> valeur hors domaine (status_code, durée négative, severity...)
  R05_UNKNOWN_APP         app_id absent du référentiel applications
  R06_DATE_INCOHERENT     event_date différente de event_ts ou de la partition du fichier
  R07_DUPLICATE_EVENT_ID  event_id déjà vu (seule la 1re occurrence est conservée)

ALERTES (WARNING) : la ligne est conservée, l'anomalie est tracée dans la
colonne dq_warnings et comptée dans audit/quality_checks.

  W01_TEAM_MISMATCH        team_id du log différent de l'équipe du référentiel
  W02_UNKNOWN_DEPLOYMENT   deployment_id absent du référentiel deployments
  W03_BUILD_MISMATCH       build_version différente de celle du déploiement
  W04_EVENT_BEFORE_DEPLOY  événement daté avant la date du déploiement référencé
  W05_ERROR_WITHOUT_CODE   statut >= 400 sans error_code
  W06_SLA_FLAG_MISMATCH    is_sla_breach source différent du recalcul (response_time > sla_ms)
  W07_SERVICE_MISMATCH     couple app/service inconnu ou endpoint différent du référentiel
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from dora_pipeline.schemas import (
    ALLOWED_ENVIRONMENTS,
    ALLOWED_SEVERITIES,
    CORRUPT_COL,
    DATE_FORMAT,
    MANDATORY_LOG_COLUMNS,
    MAX_RESPONSE_TIME_MS,
    MAX_RETRY_COUNT,
    RAW_LOG_COLUMNS,
    TIMESTAMP_FORMAT,
    TYPED_LOG_COLUMNS,
)

REJECT_RULES = {
    "R01_MALFORMED_ROW": "Ligne CSV illisible (colonnes manquantes ou en trop)",
    "R02_MISSING": "Champ obligatoire absent",
    "R03_BAD_TYPE": "Valeur non convertible dans le type attendu",
    "R04_OUT_OF_DOMAIN": "Valeur hors du domaine autorisé",
    "R05_UNKNOWN_APP": "app_id absent du référentiel applications",
    "R06_DATE_INCOHERENT": "event_date incohérente avec event_ts ou la partition",
    "R07_DUPLICATE_EVENT_ID": "event_id en double",
}

WARNING_RULES = {
    "W01_TEAM_MISMATCH": "team_id différent de l'équipe propriétaire du référentiel",
    "W02_UNKNOWN_DEPLOYMENT": "deployment_id absent du référentiel deployments",
    "W03_BUILD_MISMATCH": "build_version différente du déploiement référencé",
    "W04_EVENT_BEFORE_DEPLOY": "Événement antérieur à la date du déploiement référencé",
    "W05_ERROR_WITHOUT_CODE": "Statut HTTP >= 400 sans error_code",
    "W06_SLA_FLAG_MISMATCH": "is_sla_breach source différent du recalcul",
    "W07_SERVICE_MISMATCH": "Service ou endpoint incohérent avec le référentiel services",
}


def typed(col_name):
    return f"{col_name}__t"


def cast_logs(raw):
    """Ajoute une version typée (suffixe __t) de chaque colonne non STRING."""
    out = raw
    for col_name, data_type in TYPED_LOG_COLUMNS.items():
        out = out.withColumn(typed(col_name), F.trim(F.col(col_name)).cast(data_type))
    out = (
        out
        .withColumn(typed("event_ts"), F.to_timestamp(F.trim("event_ts"), TIMESTAMP_FORMAT))
        .withColumn(typed("event_date"), F.to_date(F.trim("event_date"), DATE_FORMAT))
    )
    return out


def classify(raw_typed, applications):
    """Calcule la colonne reject_reasons ('' si la ligne est valide)."""
    known_apps = applications.select("app_id", F.lit(True).alias("_app_known"))
    df = raw_typed.join(F.broadcast(known_apps), on="app_id", how="left")

    reasons = [F.when(F.col(CORRUPT_COL).isNotNull(), F.lit("R01_MALFORMED_ROW"))]

    for col_name in MANDATORY_LOG_COLUMNS:
        reasons.append(
            F.when(F.col(col_name).isNull() | (F.trim(F.col(col_name)) == ""),
                   F.lit(f"R02_MISSING:{col_name}"))
        )

    for col_name in list(TYPED_LOG_COLUMNS) + ["event_ts", "event_date"]:
        reasons.append(
            F.when(F.col(col_name).isNotNull() & F.col(typed(col_name)).isNull(),
                   F.lit(f"R03_BAD_TYPE:{col_name}"))
        )

    domain_checks = {
        "status_code": ~F.col(typed("status_code")).between(100, 599),
        "response_time_ms": (F.col(typed("response_time_ms")) < 0)
        | (F.col(typed("response_time_ms")) > MAX_RESPONSE_TIME_MS),
        "bytes_in": F.col(typed("bytes_in")) < 0,
        "bytes_out": F.col(typed("bytes_out")) < 0,
        "retry_count": (F.col(typed("retry_count")) < 0)
        | (F.col(typed("retry_count")) > MAX_RETRY_COUNT),
        "event_hour": ~F.col(typed("event_hour")).between(0, 23),
        "severity": ~F.col("severity").isin(ALLOWED_SEVERITIES),
        "environment": ~F.col("environment").isin(ALLOWED_ENVIRONMENTS),
    }
    for col_name, condition in domain_checks.items():
        # coalesce : une valeur nulle est déjà couverte par R02/R03
        reasons.append(F.when(F.coalesce(condition, F.lit(False)),
                              F.lit(f"R04_OUT_OF_DOMAIN:{col_name}")))

    reasons.append(
        F.when(F.col("app_id").isNotNull() & F.col("_app_known").isNull(),
               F.lit("R05_UNKNOWN_APP"))
    )
    date_incoherent = (
        (F.col(typed("event_date")) != F.to_date(F.col(typed("event_ts"))))
        | (F.trim(F.col("event_date")) != F.col("source_date"))
    )
    reasons.append(F.when(F.coalesce(date_incoherent, F.lit(False)),
                          F.lit("R06_DATE_INCOHERENT")))

    df = df.withColumn("reject_reasons", F.concat_ws(";", F.array(*reasons)))

    # R07 : dédoublonnage sur event_id parmi les lignes encore valides
    # les lignes valides sont classées en premier pour qu'un doublon rejeté pour
    # une autre raison ne fasse pas rejeter la seule occurrence valide
    window = Window.partitionBy("event_id").orderBy(
        (F.col("reject_reasons") != "").asc(), "source_file", "event_ts"
    )
    df = (
        df.withColumn(
            "_rank",
            F.when(F.col("reject_reasons") == "", F.row_number().over(window)),
        )
        .withColumn(
            "reject_reasons",
            F.when(F.col("_rank") > 1, F.lit("R07_DUPLICATE_EVENT_ID"))
             .otherwise(F.col("reject_reasons")),
        )
        .drop("_rank", "_app_known")
    )
    return df


def valid_events(classified):
    """Lignes valides : on remplace les colonnes brutes par leur version typée."""
    out = classified.filter(F.col("reject_reasons") == "")
    for col_name in list(TYPED_LOG_COLUMNS) + ["event_ts", "event_date"]:
        out = out.withColumn(col_name, F.col(typed(col_name))).drop(typed(col_name))
    return out.drop("reject_reasons", CORRUPT_COL)


def rejected_events(classified, run_id):
    """Lignes rejetées avec leurs valeurs BRUTES (preuve de ce qui a été reçu)."""
    return (
        classified.filter(F.col("reject_reasons") != "")
        .select(
            *RAW_LOG_COLUMNS,
            F.col(CORRUPT_COL).alias("raw_line"),
            "reject_reasons",
            F.split("reject_reasons", ";").getItem(0).alias("first_reject_rule"),
            "source_file",
            "source_date",
            F.substring("source_date", 1, 7).alias("source_month"),
            F.lit(run_id).alias("run_id"),
            F.current_timestamp().alias("rejected_at"),
        )
    )


def add_warning_flags(enriched):
    """Ajoute dq_warnings (liste des alertes séparées par ';')."""
    checks = [
        F.when(F.col("team_id") != F.col("ref_team_id"), F.lit("W01_TEAM_MISMATCH")),
        F.when(F.col("deployment_id").isNotNull() & F.col("deployed_at").isNull(),
               F.lit("W02_UNKNOWN_DEPLOYMENT")),
        F.when(F.col("build_version") != F.col("ref_build_version"),
               F.lit("W03_BUILD_MISMATCH")),
        F.when(F.col("event_ts") < F.col("deployed_at"), F.lit("W04_EVENT_BEFORE_DEPLOY")),
        F.when((F.col("status_code") >= 400) & F.col("error_code").isNull(),
               F.lit("W05_ERROR_WITHOUT_CODE")),
        F.when(F.col("is_sla_breach_source") != F.col("is_sla_breach"),
               F.lit("W06_SLA_FLAG_MISMATCH")),
        F.when(F.col("service_audience").isNull()
               | (F.col("endpoint") != F.col("ref_endpoint")),
               F.lit("W07_SERVICE_MISMATCH")),
    ]
    return enriched.withColumn("dq_warnings", F.concat_ws(";", F.array(*checks)))


def _rule_counts(df, column, rule_ids):
    aggs = [
        F.sum(F.when(F.instr(F.col(column), rule) > 0, 1).otherwise(0)).alias(rule)
        for rule in rule_ids
    ]
    row = df.agg(*aggs).collect()[0]
    return {rule: int(row[rule] or 0) for rule in rule_ids}


def reject_counts(classified):
    return _rule_counts(classified, "reject_reasons", list(REJECT_RULES))


def reject_breakdown(classified):
    """Détail par règle et par colonne (ex. R02_MISSING:app_id -> 3)."""
    rows = (
        classified.filter(F.col("reject_reasons") != "")
        .select(F.explode(F.split("reject_reasons", ";")).alias("reason"))
        .groupBy("reason").count()
        .collect()
    )
    return {r["reason"]: int(r["count"]) for r in rows}


def warning_counts(events):
    return _rule_counts(events, "dq_warnings", list(WARNING_RULES))
