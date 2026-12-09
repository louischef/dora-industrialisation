"""Traces d'exécution : contrôles qualité, journal des runs, résumé JSON."""
import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

QUALITY_CHECK_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("check_id", StringType()),
    StructField("check_type", StringType()),     # REJECT | WARNING | CONTROL
    StructField("description", StringType()),
    StructField("failed_count", LongType()),
    StructField("checked_count", LongType()),
    StructField("failed_ratio", DoubleType()),
    StructField("threshold", StringType()),
    StructField("status", StringType()),          # OK | WARN | KO
    StructField("details", StringType()),
    StructField("checked_at", StringType()),
])

RUN_LOG_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("status", StringType()),
    StructField("started_at", StringType()),
    StructField("ended_at", StringType()),
    StructField("duration_s", DoubleType()),
    StructField("spark_app_id", StringType()),
    StructField("base_path", StringType()),
    StructField("months", StringType()),
    StructField("partitions_read", LongType()),
    StructField("input_events", LongType()),
    StructField("valid_events", LongType()),
    StructField("rejected_events", LongType()),
    StructField("reject_ratio", DoubleType()),
    StructField("warning_events", LongType()),
    StructField("incidents", LongType()),
    StructField("summary_path", StringType()),
])


def utc_now():
    return datetime.now(timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class RunContext:
    """Accumule les informations d'un run pour l'audit."""

    def __init__(self, spark, config):
        self.started = utc_now()
        self.spark_app_id = spark.sparkContext.applicationId
        self.run_id = f"run_{self.started.strftime('%Y%m%dT%H%M%SZ')}"
        self.config = config
        self.checks = []
        self.timings = {}
        self.metrics = {}
        self.outputs = {}

    @contextmanager
    def step(self, name):
        start = time.time()
        print(f"[{self.run_id}] >> {name}", flush=True)
        yield
        self.timings[name] = round(time.time() - start, 1)
        print(f"[{self.run_id}] << {name} ({self.timings[name]} s)", flush=True)

    def add_check(self, check_id, check_type, description, failed, checked,
                  threshold="", status=None, details=""):
        ratio = round(failed / checked, 6) if checked else 0.0
        if status is None:
            status = "OK" if failed == 0 else ("WARN" if check_type != "CONTROL" else "KO")
        self.checks.append({
            "run_id": self.run_id, "check_id": check_id, "check_type": check_type,
            "description": description, "failed_count": int(failed),
            "checked_count": int(checked), "failed_ratio": float(ratio),
            "threshold": str(threshold), "status": status, "details": str(details),
            "checked_at": iso(utc_now()),
        })

    @property
    def has_blocking_failure(self):
        return any(c["status"] == "KO" for c in self.checks)

    def status(self):
        if self.has_blocking_failure:
            return "FAILED"
        if any(c["status"] == "WARN" for c in self.checks):
            return "SUCCESS_WITH_WARNINGS"
        return "SUCCESS"

    def summary(self):
        ended = utc_now()
        return {
            "run_id": self.run_id,
            "status": self.status(),
            "started_at": iso(self.started),
            "ended_at": iso(ended),
            "duration_s": round((ended - self.started).total_seconds(), 1),
            "spark_app_id": self.spark_app_id,
            "base_path": self.config.base_path,
            "months": self.metrics.get("months"),
            "metrics": self.metrics,
            "step_timings_s": self.timings,
            "quality_checks": [
                {k: c[k] for k in ("check_id", "check_type", "failed_count", "checked_count",
                                   "failed_ratio", "status", "details")}
                for c in self.checks
            ],
            "outputs": self.outputs,
        }

    def checks_df(self, spark):
        return spark.createDataFrame(self.checks, QUALITY_CHECK_SCHEMA)

    def run_log_df(self, spark, summary, summary_path):
        m = self.metrics
        row = {
            "run_id": self.run_id, "status": summary["status"],
            "started_at": summary["started_at"], "ended_at": summary["ended_at"],
            "duration_s": float(summary["duration_s"]), "spark_app_id": self.spark_app_id,
            "base_path": self.config.base_path, "months": ",".join(m.get("months", [])),
            "partitions_read": int(m.get("partitions_read", 0)),
            "input_events": int(m.get("input_events", 0)),
            "valid_events": int(m.get("valid_events", 0)),
            "rejected_events": int(m.get("rejected_events", 0)),
            "reject_ratio": float(m.get("reject_ratio", 0.0)),
            "warning_events": int(m.get("warning_events", 0)),
            "incidents": int(m.get("incidents", 0)),
            "summary_path": summary_path,
        }
        return spark.createDataFrame([row], RUN_LOG_SCHEMA)


def to_json(summary):
    return json.dumps(summary, indent=2, ensure_ascii=False, default=str)
