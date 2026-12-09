"""Configuration du job : chemins des zones et seuils métier.

Tous les chemins sont dérivés de --base-path, ce qui permet d'exécuter le même
code sur Docker (/user/hadoop/datalake), sur le cluster (/user/<compte>/datalake)
ou en local (file:///.../datalake).
"""
from dataclasses import dataclass, field


@dataclass
class Thresholds:
    # Détection d'incidents (fenêtre = 1 heure, environnement prod)
    min_events_per_window: int = 15        # en dessous, le taux n'est pas significatif
    error_burst_rate: float = 0.25         # taux de 5xx ~3x la normale observée (~8 %)
    error_burst_critical_rate: float = 0.35
    sla_degradation_rate: float = 0.55     # taux de dépassement SLA ~2x la normale (~30 %)
    dependency_outage_count: int = 6       # nb de DEPENDENCY_DOWN par dépendance et par heure (> p99,9)
    # Santé applicative (table HBase app_status), relative à la normale observée
    # (5xx ~8 %, hors SLA ~30 % par jour et par application en prod)
    health_red_error_rate: float = 0.10
    health_orange_error_rate: float = 0.09
    health_orange_sla_rate: float = 0.32
    # Qualité
    max_reject_ratio: float = 0.05         # au-delà : run en échec (quality gate)
    min_events_per_day: int = 10000        # volume minimal attendu par jour (énoncé, Docker)


@dataclass
class JobConfig:
    base_path: str
    months: list = field(default_factory=list)   # vide = tous les mois disponibles
    hbase_days: int = 7
    shuffle_partitions: int = 16
    thresholds: Thresholds = field(default_factory=Thresholds)

    @property
    def raw_logs(self):
        return f"{self.base_path}/raw/application_logs"

    def reference(self, name):
        return f"{self.base_path}/reference/{name}"

    def processed(self, name):
        return f"{self.base_path}/processed/{name}"

    def audit(self, name):
        return f"{self.base_path}/audit/{name}"
