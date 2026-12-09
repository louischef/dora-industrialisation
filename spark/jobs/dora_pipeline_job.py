"""Job Spark DORA : raw -> contrôles -> processed + audit + préparation HBase.

Exemple (Docker) :
  spark-submit --master yarn --deploy-mode client --py-files dora_pipeline.zip \\
      jobs/dora_pipeline_job.py --base-path /user/hadoop/datalake

Unité de retraitement = le mois. Relancer le job sur un mois recalcule et
remplace toutes les sorties de ce mois (idempotent), sans toucher aux autres.
"""
import argparse
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dora_pipeline import io
from dora_pipeline.audit import RunContext, to_json
from dora_pipeline.config import JobConfig, Thresholds
from dora_pipeline.hbase_export import build_hbase_exports, importtsv_columns
from dora_pipeline.incidents import detect_incidents
from dora_pipeline.metrics import build_app_daily_metrics, build_team_daily_metrics
from dora_pipeline.quality import (
    REJECT_RULES,
    WARNING_RULES,
    cast_logs,
    classify,
    reject_breakdown,
    reject_counts,
    rejected_events,
    valid_events,
    warning_counts,
)
from dora_pipeline.schemas import REFERENCE_SCHEMAS
from dora_pipeline.transforms import enrich_events


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Pipeline Spark DORA - projet 08")
    p.add_argument("--base-path", required=True, help="Racine du Data Lake (ex. /user/hadoop/datalake)")
    p.add_argument("--months", default="", help="Mois à (re)traiter, ex. 2026-01,2026-02. Vide = tous")
    p.add_argument("--hbase-days", type=int, default=7, help="Taille de la fenêtre chaude HBase (jours)")
    p.add_argument("--shuffle-partitions", type=int, default=16)
    p.add_argument("--max-reject-ratio", type=float, default=0.05)
    p.add_argument("--min-events-per-day", type=int, default=10000)
    return p.parse_args(argv)


def build_spark(config):
    return (
        SparkSession.builder.appName("dora-industrialisation")
        # 900k lignes : 200 partitions de shuffle (défaut) = 200 tâches minuscules
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        # valeurs de partition lues comme chaînes ("01" reste "01")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def check_references(ctx, refs):
    for name, (_schema, keys) in REFERENCE_SCHEMAS.items():
        df = refs[name]
        total = df.count()
        distinct = df.select(*keys).distinct().count()
        nulls = df.filter(" OR ".join(f"{k} IS NULL" for k in keys)).count()
        failed = (total - distinct) + nulls + (1 if total == 0 else 0)
        ctx.add_check(f"C04_REF_{name.upper()}", "CONTROL",
                      f"Référentiel {name} non vide, clé {'+'.join(keys)} unique et renseignée",
                      failed, max(total, 1), threshold="0",
                      details=f"lignes={total}, cles_distinctes={distinct}, cles_nulles={nulls}")


def main(argv=None):
    args = parse_args(argv)
    config = JobConfig(
        base_path=args.base_path.rstrip("/"),
        months=[m.strip() for m in args.months.split(",") if m.strip()],
        hbase_days=args.hbase_days,
        shuffle_partitions=args.shuffle_partitions,
        thresholds=Thresholds(max_reject_ratio=args.max_reject_ratio,
                              min_events_per_day=args.min_events_per_day),
    )
    spark = build_spark(config)
    spark.sparkContext.setLogLevel("WARN")
    ctx = RunContext(spark, config)
    t = config.thresholds

    # ------------------------------------------------------------ 1. lecture
    with ctx.step("lecture"):
        partitions = io.list_raw_partitions(spark, config)
        if not partitions:
            raise SystemExit(f"Aucune partition trouvée sous {config.raw_logs} pour {config.months or 'tous les mois'}")
        dates = [d for d, _ in partitions]
        months = sorted({d[:7] for d in dates})
        ctx.metrics.update({"months": months, "partitions_read": len(partitions),
                            "first_date": dates[0], "last_date": dates[-1]})
        refs = io.read_references(spark, config)
        for df in refs.values():
            df.cache()
        check_references(ctx, refs)
        raw = io.read_raw_logs(spark, config, [p for _, p in partitions])

    # -------------------------------------------------- 2. typage + rejets
    with ctx.step("controles_qualite"):
        classified = classify(cast_logs(raw), refs["applications"]).persist(StorageLevel.MEMORY_AND_DISK)
        input_count = classified.count()
        counts = reject_counts(classified)
        breakdown = reject_breakdown(classified)
        rejected_count = classified.filter(F.col("reject_reasons") != "").count()
        valid_count = input_count - rejected_count
        reject_ratio = rejected_count / input_count if input_count else 0.0
        ctx.metrics.update({"input_events": input_count, "valid_events": valid_count,
                            "rejected_events": rejected_count,
                            "reject_ratio": round(reject_ratio, 6),
                            "reject_breakdown": breakdown})
        for rule, description in REJECT_RULES.items():
            ctx.add_check(rule, "REJECT", description, counts[rule], input_count, threshold="0")

        ctx.add_check("C01_RECONCILIATION", "CONTROL",
                      "Événements lus = valides + rejetés (aucune ligne perdue)",
                      abs(input_count - valid_count - rejected_count), input_count, threshold="0")
        ctx.add_check("C06_QUALITY_GATE", "CONTROL",
                      f"Taux de rejet <= {t.max_reject_ratio}",
                      rejected_count, input_count, threshold=t.max_reject_ratio,
                      status="OK" if reject_ratio <= t.max_reject_ratio else "KO")

        per_day = {r["source_date"]: r["count"] for r in
                   classified.groupBy("source_date").count().collect()}
        low_days = sorted(d for d in dates if per_day.get(d, 0) < t.min_events_per_day)
        ctx.add_check("C03_DAILY_VOLUME", "CONTROL",
                      f"Au moins {t.min_events_per_day} événements par jour lu",
                      len(low_days), len(dates), threshold=t.min_events_per_day,
                      details=",".join(low_days[:20]))
        ctx.metrics["events_per_day_min"] = min(per_day.values()) if per_day else 0
        ctx.metrics["events_per_day_max"] = max(per_day.values()) if per_day else 0

    # ------------------------------------------------- 3. rejets -> audit
    with ctx.step("ecriture_rejets"):
        rej_path = config.audit("rejected_events")
        io.clear_partitions(spark, rej_path, "source_month", months)
        rejected_events(classified, ctx.run_id).write.mode("append") \
            .partitionBy("source_month").parquet(rej_path)
        ctx.outputs["rejected_events"] = io.dataset_stats(spark, rej_path)

    if ctx.has_blocking_failure:
        print("Quality gate KO : la zone processed n'est pas mise à jour.", flush=True)
    else:
        # ---------------------------------------- 4. enrichissement
        with ctx.step("enrichissement"):
            events = enrich_events(valid_events(classified), refs, ctx.run_id) \
                .persist(StorageLevel.MEMORY_AND_DISK)
            events_count = events.count()
            dup = events_count - events.select("event_id").distinct().count()
            ctx.add_check("C02_UNIQUE_EVENT_ID", "CONTROL", "event_id unique dans processed/events",
                          dup, events_count, threshold="0")
            warnings = warning_counts(events)
            for rule, description in WARNING_RULES.items():
                ctx.add_check(rule, "WARNING", description, warnings[rule], events_count)
            ctx.metrics["warning_events"] = events.filter(F.col("dq_warnings") != "").count()
            ctx.metrics["warning_breakdown"] = warnings
        classified.unpersist()

        # ---------------------------------------- 5. événements enrichis
        with ctx.step("ecriture_events"):
            path = config.processed("events")
            io.write_partitioned_parquet(spark, config, events, path, "event_date", dates,
                                         sort_cols=["app_id", "event_ts"])
            ctx.outputs["events"] = io.dataset_stats(spark, path)

        # ---------------------------------------- 6. indicateurs + incidents
        with ctx.step("indicateurs"):
            app_daily = build_app_daily_metrics(events).cache()
            team_daily = build_team_daily_metrics(events, refs["team_budgets"]).cache()
            for name, df in [("app_daily_metrics", app_daily), ("team_daily_metrics", team_daily)]:
                path = config.processed(name)
                io.write_partitioned_parquet(spark, config, df, path, "event_month", months,
                                             sort_cols=["event_date"])
                ctx.outputs[name] = io.dataset_stats(spark, path)
            no_budget = team_daily.filter(~F.col("budget_available"))
            no_budget_count = no_budget.count()
            missing_years = sorted({r["budget_year"] for r in no_budget.select("budget_year").distinct().collect()})
            # non bloquant : les indicateurs restent valables, seul le coût est inconnu
            ctx.add_check("C05_BUDGET_COVERAGE", "CONTROL",
                          "Chaque équipe-jour dispose d'un budget pour son année",
                          no_budget_count, team_daily.count(), threshold="0",
                          status="OK" if no_budget_count == 0 else "WARN",
                          details=f"annees_sans_budget={missing_years}")

        with ctx.step("incidents"):
            incidents = detect_incidents(events, config, ctx.run_id).cache()
            path = config.processed("incidents")
            io.write_partitioned_parquet(spark, config, incidents, path, "event_month", months,
                                         sort_cols=["window_start"])
            ctx.outputs["incidents"] = io.dataset_stats(spark, path)
            by_type = {r["incident_type"]: r["count"] for r in incidents.groupBy("incident_type").count().collect()}
            ctx.metrics["incidents"] = sum(by_type.values())
            ctx.metrics["incidents_by_type"] = by_type

        # ---------------------------------------- 7. préparation HBase
        with ctx.step("staging_hbase"):
            # HBase reflète TOUTE la zone processed, pas seulement les mois de ce run :
            # on relit donc les jeux publiés (la lecture de events est limitée par
            # partition à la fenêtre chaude).
            all_events = spark.read.parquet(config.processed("events")) \
                .withColumn("event_date", F.to_date("event_date"))
            all_app_daily = spark.read.parquet(config.processed("app_daily_metrics"))
            all_incidents = spark.read.parquet(config.processed("incidents"))
            exports, window = build_hbase_exports(all_events, all_app_daily, all_incidents, config)
            ctx.metrics["hbase_hot_window"] = {"start": window[0], "end": window[1]}
            hbase_counts = {}
            for table, df in exports.items():
                path = config.processed(f"hbase_staging/{table}")
                io.write_tsv(spark, config, df, path)
                io.write_text_file(spark, f"{path}/_importtsv_columns.txt", importtsv_columns(table) + "\n")
                hbase_counts[table] = df.count()
                ctx.outputs[f"hbase_staging/{table}"] = io.dataset_stats(spark, path)
            ctx.metrics["hbase_rows"] = hbase_counts

    # ------------------------------------------------------------ 8. audit
    summary = ctx.summary()
    summary_path = config.audit(f"run_summaries/{ctx.run_id}.json")
    io.append_parquet(config, ctx.checks_df(spark), config.audit("quality_checks"))
    io.append_parquet(config, ctx.run_log_df(spark, summary, summary_path), config.audit("runs"))
    io.write_text_file(spark, summary_path, to_json(summary))

    print("=" * 70)
    print(to_json(summary))
    print("=" * 70)
    print(f"Résumé d'exécution : {summary_path}")
    spark.stop()
    return 0 if summary["status"] != "FAILED" else 2


if __name__ == "__main__":
    sys.exit(main())
