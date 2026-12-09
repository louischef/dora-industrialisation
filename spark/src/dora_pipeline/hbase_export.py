"""Préparation des données chargées dans HBase (fichiers TSV pour ImportTsv).

HBase n'est PAS une copie du Data Lake : on n'y met que ce qui doit être lu en
quelques millisecondes par clé.

  incidents      tous les incidents détectés          RowKey = incident_id
  app_status     statut journalier par application    RowKey = app_id (1 version par jour)
  app_events     événements à investiguer, fenêtre chaude (N derniers jours, prod)
                                                       RowKey = app_id#yyyyMMddHHmmss#request_id
  request_index  index request_id -> événement, même périmètre que app_events
                                                       RowKey = <2 derniers chiffres>#request_id

Chaque dossier TSV est accompagné d'un fichier _importtsv_columns.txt (ignoré
par MapReduce car il commence par '_') qui donne le mapping des colonnes : le
script de chargement le lit, la définition n'existe donc qu'à un seul endroit.
"""
from datetime import timedelta

from pyspark.sql import functions as F


def _tables():
    """Colonnes de chaque table (construit à l'exécution : il faut une session Spark active)."""
    return {
        "incidents": [
            ("HBASE_ROW_KEY", F.col("incident_id")),
            ("d:incident_type", F.col("incident_type")),
            ("d:severity", F.col("severity")),
            ("d:app_id", F.col("app_id")),
            ("d:team_id", F.col("team_id")),
            ("d:dependency", F.col("dependency")),
            ("d:affected_apps", F.col("affected_apps")),
            ("d:window_start", F.date_format("window_start", "yyyy-MM-dd HH:mm:ss")),
            ("d:window_end", F.date_format("window_end", "yyyy-MM-dd HH:mm:ss")),
            ("d:event_count", F.col("event_count")),
            ("d:impacted_event_count", F.col("impacted_event_count")),
            ("d:metric_value", F.col("metric_value")),
            ("d:threshold", F.col("threshold")),
            ("d:status", F.col("status")),
            ("l:sample_request_ids", F.col("sample_request_ids")),
            ("l:events_hdfs_path", F.col("events_hdfs_path")),
            ("l:hive_partition", F.concat(F.lit("incidents/event_month="), F.col("event_month"))),
            ("l:detection_rule", F.col("detection_rule")),
            ("l:run_id", F.col("run_id")),
        ],
        "app_status": [
            ("HBASE_ROW_KEY", F.col("app_id")),
            ("HBASE_TS_KEY", F.col("version_ts")),
            ("s:event_date", F.col("event_date")),
            ("s:health", F.col("health")),
            ("s:last_event_ts", F.date_format("last_event_ts", "yyyy-MM-dd HH:mm:ss")),
            ("s:last_status_code", F.col("last_status_code")),
            ("s:last_severity", F.col("last_severity")),
            ("s:event_count", F.col("event_count")),
            ("s:server_error_rate", F.col("server_error_rate")),
            ("s:availability_pct", F.col("availability_pct")),
            ("s:sla_breach_rate", F.col("sla_breach_rate")),
            ("s:p95_response_time_ms", F.col("p95_response_time_ms")),
            ("s:incident_count", F.col("incident_count")),
            ("s:events_hdfs_path", F.col("events_hdfs_path")),
        ],
        "app_events": [
            ("HBASE_ROW_KEY", F.col("app_events_rowkey")),
            ("e:event_id", F.col("event_id")),
            ("e:request_id", F.col("request_id")),
            ("e:event_ts", F.date_format("event_ts", "yyyy-MM-dd HH:mm:ss")),
            ("e:status_code", F.col("status_code")),
            ("e:severity", F.col("severity")),
            ("e:response_time_ms", F.col("response_time_ms")),
            ("e:sla_ms", F.col("sla_ms")),
            ("e:is_sla_breach", F.col("is_sla_breach").cast("string")),
            ("e:error_code", F.col("error_code")),
            ("e:endpoint", F.col("endpoint")),
            ("e:dependency", F.col("dependency")),
            ("e:build_version", F.col("build_version")),
            ("e:pod_name", F.col("pod_name")),
            ("l:trace_id", F.col("trace_id")),
            ("l:hdfs_partition", F.col("events_hdfs_path")),
        ],
        "request_index": [
            ("HBASE_ROW_KEY", F.col("request_rowkey")),
            ("r:app_id", F.col("app_id")),
            ("r:event_date", F.col("event_date_str")),
            ("r:event_ts", F.date_format("event_ts", "yyyy-MM-dd HH:mm:ss")),
            ("r:status_code", F.col("status_code")),
            ("r:severity", F.col("severity")),
            ("r:response_time_ms", F.col("response_time_ms")),
            ("r:app_events_rowkey", F.col("app_events_rowkey")),
            ("r:hdfs_partition", F.col("events_hdfs_path")),
        ],
    }


def importtsv_columns(table):
    return ",".join(name for name, _ in _tables()[table])


def _project(df, table):
    return df.select(*[expr.cast("string").alias(f"c{i}") for i, (_, expr) in enumerate(_tables()[table])])


def build_hbase_exports(events, app_daily, incidents, config):
    """Retourne {table: DataFrame à écrire en TSV} et la fenêtre chaude (début, fin)."""
    max_date = events.agg(F.max("event_date")).collect()[0][0]
    start_date = max_date - timedelta(days=config.hbase_days - 1)
    window_start = F.lit(start_date)

    hot = (
        events
        .filter((F.col("event_date") >= window_start) & (F.col("environment") == "prod"))
        .withColumn("event_date_str", F.date_format("event_date", "yyyy-MM-dd"))
        .withColumn("events_hdfs_path",
                    F.concat(F.lit(config.processed("events") + "/event_date="), F.col("event_date_str")))
    )
    to_investigate = (
        hot.filter(F.col("is_server_error") | F.col("is_sla_breach") | (F.col("severity") != "INFO"))
        .withColumn("app_events_rowkey",
                    F.concat_ws("#", "app_id", F.date_format("event_ts", "yyyyMMddHHmmss"), "request_id"))
        # sel = 2 derniers chiffres du request_id : répartit les écritures
        # séquentielles (req-AAAAMMJJ-00000001, ...00000002...) sur 100 préfixes
        .withColumn("request_rowkey",
                    F.concat_ws("#", F.substring("request_id", -2, 2), "request_id"))
    )

    # dernier événement connu de chaque application, chaque jour
    last_event = (
        hot.groupBy("app_id", "event_date_str")
        .agg(F.max_by(F.struct("event_ts", "status_code", "severity"), "event_ts").alias("last"))
        .select("app_id", "event_date_str",
                F.col("last.event_ts").alias("last_event_ts"),
                F.col("last.status_code").alias("last_status_code"),
                F.col("last.severity").alias("last_severity"))
    )
    incident_count = (
        incidents.filter(F.col("app_id") != "multi")
        .groupBy("app_id", F.col("event_date").alias("event_date_str"))
        .agg(F.count("*").alias("incident_count"))
    )
    t = config.thresholds
    status = (
        app_daily.filter(F.col("environment") == "prod")
        .withColumnRenamed("event_date", "event_date_str")
        .join(last_event, ["app_id", "event_date_str"], "inner")
        .join(incident_count, ["app_id", "event_date_str"], "left")
        .fillna({"incident_count": 0})
        .withColumn(
            "health",
            F.when((F.col("server_error_rate") >= t.health_red_error_rate)
                   | (F.col("incident_count") >= 2), "RED")
             .when((F.col("server_error_rate") >= t.health_orange_error_rate)
                   | (F.col("sla_breach_rate") >= t.health_orange_sla_rate)
                   | (F.col("incident_count") >= 1), "ORANGE")
             .otherwise("GREEN"),
        )
        # version HBase = fin de journée : un get VERSIONS=>7 donne l'historique
        .withColumn("version_ts",
                    (F.unix_timestamp(F.concat(F.col("event_date_str"), F.lit(" 23:59:59")),
                                      "yyyy-MM-dd HH:mm:ss") * 1000).cast("long"))
        .withColumn("event_date", F.col("event_date_str"))
        .withColumn("events_hdfs_path",
                    F.concat(F.lit(config.processed("events") + "/event_date="), F.col("event_date_str")))
    )

    exports = {
        "incidents": _project(incidents, "incidents"),
        "app_status": _project(status, "app_status"),
        "app_events": _project(to_investigate, "app_events"),
        "request_index": _project(to_investigate, "request_index"),
    }
    return exports, (str(start_date), str(max_date))
