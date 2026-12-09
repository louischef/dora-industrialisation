"""Construit un petit Data Lake de test avec des lignes volontairement invalides.

Le jeu fourni par l'enseignant ne contient aucune ligne invalide : ce jeu de
test sert à PROUVER que chaque règle de rejet fonctionne.

Usage :
  python3 spark/tests/make_test_datalake.py <datalake_fourni> <dossier_sortie>
Puis :
  spark-submit --master local[2] --py-files dora_pipeline.zip jobs/dora_pipeline_job.py \
      --base-path file://<dossier_sortie> --min-events-per-day 0 --max-reject-ratio 0.5
"""
import csv
import shutil
import sys
from pathlib import Path

DAYS = [("2026", "01", "14"), ("2026", "01", "15")]


def main():
    source, target = Path(sys.argv[1]), Path(sys.argv[2])
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(source / "reference", target / "reference")
    for y, m, d in DAYS:
        part = f"raw/application_logs/year={y}/month={m}/day={d}"
        (target / part).mkdir(parents=True)
        with open(source / part / "application_logs.csv", encoding="utf-8") as src:
            lines = src.readlines()
        # 2 000 premières lignes réelles par jour
        (target / part / "application_logs.csv").write_text("".join(lines[:2001]), encoding="utf-8")

    part = target / "raw/application_logs/year=2026/month=01/day=15"
    with open(part / "application_logs.csv", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames
        good = [row for _, row in zip(range(20), reader)]

    def variant(base, **changes):
        row = dict(base)
        row.update(changes)
        return row

    bad_rows = [
        ("R02 app_id manquant", variant(good[0], event_id="bad-0001", app_id="")),
        ("R03 response_time_ms non numérique", variant(good[1], event_id="bad-0002", response_time_ms="abc")),
        ("R03 event_ts illisible", variant(good[2], event_id="bad-0003", event_ts="15/01/2026 10:00")),
        ("R04 status_code hors domaine", variant(good[3], event_id="bad-0004", status_code="999")),
        ("R04 severity inconnue", variant(good[4], event_id="bad-0005", severity="FATAL")),
        ("R04 durée négative", variant(good[5], event_id="bad-0006", response_time_ms="-12")),
        ("R05 application inconnue", variant(good[6], event_id="bad-0007", app_id="ghost-app")),
        ("R06 date incohérente", variant(good[7], event_id="bad-0008", event_date="2026-01-14")),
        ("R07 doublon exact", dict(good[8])),
        ("W01 alerte équipe (non rejetée)", variant(good[9], event_id="warn-0001", team_id="team_unknown")),
    ]
    injected = part / "application_logs_injected.csv"
    with open(injected, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=header)
        writer.writeheader()
        for _label, row in bad_rows:
            writer.writerow(row)
        f.write("ligne,tronquee,sans,assez,de,colonnes\n")  # R01
    print(f"Data Lake de test : {target}")
    for label, _ in bad_rows:
        print(" -", label)
    print(" - R01 ligne mal formée")
    print("Attendu : 10 rejets (dont 1 doublon), 1 alerte W01 supplémentaire")


if __name__ == "__main__":
    main()
