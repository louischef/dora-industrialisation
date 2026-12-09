"""Validation hors cluster des scripts Hive (syntaxe + correspondance des schémas).

Exécute les fichiers hive/*.hql avec Spark SQL en mode Hive (métastore Derby
local), sur un Data Lake local déjà traité par le job Spark. Cela ne remplace
pas une exécution réelle sous beeline (Hive 4 / MapReduce), mais détecte les
erreurs de DDL, de noms de colonnes ou de types Parquet avant la démo.

Usage :
  python3 spark/tests/validate_hql_with_spark.py /chemin/absolu/datalake
"""
import os
import re
import sys

from pyspark.sql import SparkSession

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
HIVE_DIR = os.path.join(ROOT, "hive")

FILES = [
    "00_database.hql", "01_raw_reference_tables.hql", "02_processed_tables.hql",
    "03_audit_tables.hql", "04_repair_partitions.hql",
    "10_requetes_livrables.hql", "11_partitions_demo.hql",
]


def statements(path, variables):
    text = open(path, encoding="utf-8").read()
    for key, value in variables.items():
        text = text.replace("${hivevar:%s}" % key, value)
    text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    for stmt in text.split(";"):
        stmt = stmt.strip()
        if stmt:
            yield stmt


def main():
    base = sys.argv[1].rstrip("/")
    day = sys.argv[2] if len(sys.argv) > 2 else "2026-01-15"
    variables = {"DB": "dora_test", "BASE": "file://" + base, "MONTH": day[:7], "DAY": day,
                 "Y": day[:4], "M": day[5:7], "D": day[8:10]}
    spark = (SparkSession.builder.master("local[2]")
             .config("spark.sql.warehouse.dir", "/tmp/dora_hql_warehouse")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    errors = 0
    for name in FILES:
        for stmt in statements(os.path.join(HIVE_DIR, name), variables):
            head = re.sub(r"\s+", " ", stmt)[:90]
            if stmt.upper().startswith("EXPLAIN DEPENDENCY") or stmt.upper().startswith("SET HIVE."):
                print(f"[SKIP hive-only] {name}: {head}")
                continue
            try:
                rows = spark.sql(stmt).collect()
                print(f"[OK] {name}: {head}  -> {len(rows)} ligne(s)")
                for row in rows[:5]:
                    print("      ", tuple(row))
            except Exception as exc:  # noqa: BLE001
                errors += 1
                print(f"[ERREUR] {name}: {head}\n    {str(exc).splitlines()[0]}")
    spark.stop()
    print(f"\n{errors} erreur(s)")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
