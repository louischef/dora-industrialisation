"""Lectures, écritures et accès au système de fichiers (HDFS ou local).

L'accès au FileSystem passe par l'API Hadoop de la JVM Spark : le même code
fonctionne avec hdfs://, file:// ou un chemin relatif au fs.defaultFS.
"""
import re

from pyspark.sql import functions as F

from dora_pipeline.schemas import CORRUPT_COL, RAW_LOG_SCHEMA, REFERENCE_SCHEMAS

PARTITION_RE = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})")


# ------------------------------------------------------------------ FileSystem
def _fs_and_path(spark, path):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs, hpath


def path_exists(spark, path):
    fs, hpath = _fs_and_path(spark, path)
    return fs.exists(hpath)


def delete_path(spark, path):
    fs, hpath = _fs_and_path(spark, path)
    if fs.exists(hpath):
        fs.delete(hpath, True)


def write_text_file(spark, path, content):
    fs, hpath = _fs_and_path(spark, path)
    out = fs.create(hpath, True)
    out.write(bytearray(content.encode("utf-8")))
    out.close()


def dataset_stats(spark, path):
    """Nombre de fichiers de données et volume (octets) sous un chemin."""
    fs, hpath = _fs_and_path(spark, path)
    if not fs.exists(hpath):
        return {"path": path, "files": 0, "bytes": 0, "partitions": 0}
    files, size, partitions = 0, 0, set()
    it = fs.listFiles(hpath, True)
    while it.hasNext():
        status = it.next()
        name = status.getPath().getName()
        if name.startswith("_") or name.startswith("."):
            continue
        files += 1
        size += status.getLen()
        partitions.add(status.getPath().getParent().toString())
    return {"path": path, "files": files, "bytes": size, "partitions": len(partitions)}


def assert_not_raw(config, path):
    """Garde-fou : aucun traitement ne doit écrire dans la zone raw."""
    if path.rstrip("/").startswith(f"{config.base_path}/raw"):
        raise ValueError(f"Écriture interdite dans la zone raw : {path}")


# ------------------------------------------------------------------- lectures
def list_raw_partitions(spark, config):
    """Liste les dossiers year=/month=/day= présents, filtrés sur les mois demandés."""
    fs, root = _fs_and_path(spark, config.raw_logs)
    pattern = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(
        f"{config.raw_logs}/year=*/month=*/day=*"
    )
    statuses = fs.globStatus(pattern) or []
    partitions = []
    for status in statuses:
        if not status.isDirectory():
            continue
        match = PARTITION_RE.search(status.getPath().toString())
        if not match:
            continue
        year, month, day = match.groups()
        if config.months and f"{year}-{month}" not in config.months:
            continue
        partitions.append((f"{year}-{month}-{day}", status.getPath().toString()))
    return sorted(partitions)


def read_raw_logs(spark, config, partition_paths):
    """Lit uniquement les partitions demandées (pas de scan complet de raw).

    - mode PERMISSIVE + colonne _corrupt_record : une ligne mal formée n'arrête
      pas le job, elle est conservée pour être rejetée et auditée ;
    - basePath : Spark reconstitue les colonnes year/month/day depuis le chemin.
    """
    return (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COL)
        .option("basePath", config.raw_logs)
        .schema(RAW_LOG_SCHEMA)
        .csv(partition_paths)
        .withColumn("source_file", F.input_file_name())
        .withColumn("source_date", F.concat_ws("-", "year", "month", "day"))
        .drop("year", "month", "day")
    )


def read_references(spark, config):
    refs = {}
    for name, (schema, _keys) in REFERENCE_SCHEMAS.items():
        refs[name] = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")  # un référentiel invalide doit arrêter le run
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss")
            .schema(schema)
            .csv(config.reference(name))
        )
    return refs


# ------------------------------------------------------------------- écritures
def clear_partitions(spark, path, column, values):
    """Supprime les partitions qui vont être recalculées (idempotence).

    On n'utilise pas seulement l'overwrite dynamique de Spark : il ne supprime
    pas une partition qui devient vide (ex. un jour sans rejet ni incident),
    ce qui laisserait des données périmées d'un run précédent.
    """
    for value in values:
        delete_path(spark, f"{path}/{column}={value}")


def write_partitioned_parquet(spark, config, df, path, partition_col, partition_values,
                              sort_cols=None):
    """Écrit un dataset partitionné avec 1 fichier Parquet par partition."""
    assert_not_raw(config, path)
    clear_partitions(spark, path, partition_col, partition_values)
    out = df.repartition(F.col(partition_col))
    if sort_cols:
        out = out.sortWithinPartitions(*sort_cols)
    out.write.mode("append").partitionBy(partition_col).parquet(path)


def append_parquet(config, df, path):
    assert_not_raw(config, path)
    df.coalesce(1).write.mode("append").parquet(path)


def write_tsv(spark, config, df, path):
    """Fichiers TSV sans en-tête ni guillemets, au format attendu par ImportTsv."""
    assert_not_raw(config, path)
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("sep", "\t")
        .option("header", False)
        .option("quote", "\u0000")
        .option("nullValue", "")
        .option("emptyValue", "")
        .csv(path)
    )
