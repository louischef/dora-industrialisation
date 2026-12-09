"""Schémas du projet DORA.

Les logs bruts sont lus en STRING (colonne par colonne) pour pouvoir conserver
la valeur d'origine d'une ligne rejetée. Le typage est ensuite fait de façon
explicite dans quality.cast_logs(), ce qui permet de distinguer :
  - une valeur absente (règle R02),
  - une valeur présente mais non typable (règle R03).

Les référentiels sont petits et maîtrisés : ils sont lus directement avec un
schéma typé.
"""
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CORRUPT_COL = "_corrupt_record"

# Ordre exact des colonnes du CSV fourni (en-tête des fichiers application_logs.csv)
RAW_LOG_COLUMNS = [
    "event_id", "event_ts", "event_date", "event_hour", "app_id", "team_id",
    "service_name", "environment", "region", "endpoint", "event_type", "severity",
    "status_code", "response_time_ms", "bytes_in", "bytes_out", "request_id",
    "trace_id", "session_id", "user_type", "channel", "dependency", "deployment_id",
    "build_version", "host", "pod_name", "retry_count", "error_code",
    "is_sla_breach", "message",
]

RAW_LOG_SCHEMA = StructType(
    [StructField(c, StringType(), True) for c in RAW_LOG_COLUMNS]
    + [StructField(CORRUPT_COL, StringType(), True)]
)

# Typage cible des colonnes non STRING. Les timestamps sont traités à part.
TYPED_LOG_COLUMNS = {
    "event_hour": IntegerType(),
    "status_code": IntegerType(),
    "response_time_ms": IntegerType(),
    "bytes_in": LongType(),
    "bytes_out": LongType(),
    "retry_count": IntegerType(),
    "is_sla_breach": BooleanType(),
}
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
DATE_FORMAT = "yyyy-MM-dd"

# Champs sans lesquels un événement est inexploitable (rejet R02)
MANDATORY_LOG_COLUMNS = [
    "event_id", "event_ts", "event_date", "app_id", "status_code",
    "response_time_ms", "request_id", "severity", "environment",
]

# Domaines de valeurs autorisés (rejet R04)
ALLOWED_SEVERITIES = ["INFO", "WARN", "ERROR"]
ALLOWED_ENVIRONMENTS = ["prod", "preprod", "staging", "dev"]
MAX_RESPONSE_TIME_MS = 600000  # 10 minutes : au-delà, valeur jugée aberrante
MAX_RETRY_COUNT = 10

# ---------------------------------------------------------------- référentiels
APPLICATIONS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("app_name", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("criticality", StringType(), True),
    StructField("runtime", StringType(), True),
    StructField("tier", StringType(), True),
    StructField("primary_region", StringType(), True),
])

TEAMS_SCHEMA = StructType([
    StructField("team_id", StringType(), False),
    StructField("team_name", StringType(), True),
    StructField("domain", StringType(), True),
    StructField("location", StringType(), True),
])

TEAM_BUDGETS_SCHEMA = StructType([
    StructField("team_id", StringType(), False),
    StructField("budget_year", IntegerType(), True),
    StructField("currency", StringType(), True),
    StructField("annual_budget", LongType(), True),
    StructField("cloud_budget", LongType(), True),
    StructField("run_budget", LongType(), True),
    StructField("compliance_budget", LongType(), True),
    StructField("run_budget_ratio", DoubleType(), True),
    StructField("budget_domain", StringType(), True),
])

SERVICES_SCHEMA = StructType([
    StructField("service_name", StringType(), False),
    StructField("app_id", StringType(), False),
    StructField("endpoint", StringType(), True),
    StructField("audience", StringType(), True),
    StructField("criticality", StringType(), True),
])

SLA_CONTRACTS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("sla_ms", IntegerType(), True),
    StructField("availability_target", DoubleType(), True),
    StructField("rto_minutes", IntegerType(), True),
    StructField("rpo_minutes", IntegerType(), True),
])

DEPLOYMENTS_SCHEMA = StructType([
    StructField("deployment_id", StringType(), False),
    StructField("app_id", StringType(), True),
    StructField("build_version", StringType(), True),
    StructField("deployed_at", TimestampType(), True),
    StructField("strategy", StringType(), True),
])

REFERENCE_SCHEMAS = {
    "applications": (APPLICATIONS_SCHEMA, ["app_id"]),
    "teams": (TEAMS_SCHEMA, ["team_id"]),
    "team_budgets": (TEAM_BUDGETS_SCHEMA, ["team_id", "budget_year"]),
    "services": (SERVICES_SCHEMA, ["app_id", "service_name"]),
    "sla_contracts": (SLA_CONTRACTS_SCHEMA, ["app_id"]),
    "deployments": (DEPLOYMENTS_SCHEMA, ["deployment_id"]),
}
