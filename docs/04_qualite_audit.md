# 4. Qualité, contrôles et audit

## Règles de rejet (bloquantes pour la ligne)

| Règle | Condition | Exemple |
|---|---|---|
| R01_MALFORMED_ROW | ligne CSV illisible (nombre de colonnes incorrect) | ligne tronquée |
| R02_MISSING:&lt;col&gt; | champ obligatoire vide | `app_id` vide |
| R03_BAD_TYPE:&lt;col&gt; | valeur présente mais non convertible | `response_time_ms = "abc"`, date au format `15/01/2026` |
| R04_OUT_OF_DOMAIN:&lt;col&gt; | valeur hors domaine | `status_code = 999`, `severity = FATAL`, durée négative |
| R05_UNKNOWN_APP | `app_id` absent du référentiel `applications` | `ghost-app` |
| R06_DATE_INCOHERENT | `event_date` ≠ date de `event_ts` ou ≠ dossier `day=` du fichier | événement du 14 rangé dans le dossier du 15 |
| R07_DUPLICATE_EVENT_ID | `event_id` déjà vu parmi les lignes valides | même ligne envoyée deux fois |

Une ligne peut violer plusieurs règles : `reject_reasons` les liste toutes,
`first_reject_rule` donne la première. Les lignes rejetées sont écrites dans
`audit/rejected_events` **avec leurs valeurs brutes** (en STRING), le fichier
source et le `run_id`.

Pour R07, les lignes valides sont classées avant les autres : un doublon déjà
rejeté pour une autre raison ne fait pas rejeter la seule occurrence valide.

## Alertes (la ligne est conservée)

| Alerte | Condition | Résultat sur le jeu fourni |
|---|---|---|
| W01_TEAM_MISMATCH | `team_id` ≠ équipe propriétaire du référentiel | 0 |
| W02_UNKNOWN_DEPLOYMENT | `deployment_id` absent du référentiel | 0 |
| W03_BUILD_MISMATCH | `build_version` ≠ version du déploiement | 0 |
| W04_EVENT_BEFORE_DEPLOY | événement antérieur à la date du déploiement référencé | **428 554 (47,6 %)** |
| W05_ERROR_WITHOUT_CODE | statut ≥ 400 sans `error_code` | **89 761** |
| W06_SLA_FLAG_MISMATCH | `is_sla_breach` reçu ≠ recalcul `response_time_ms > sla_ms` | 0 |
| W07_SERVICE_MISMATCH | couple application/service inconnu ou endpoint différent | 0 |

Pourquoi ne pas rejeter W04 et W05 : l'événement lui-même est fiable (date,
application, statut, durée). C'est le référentiel ou l'instrumentation qui est
en cause. Rejeter ferait perdre la moitié des données pour un défaut qui n'est
pas dans la donnée elle-même.

## Contrôles du run

| Contrôle | Condition | Effet si échec |
|---|---|---|
| C01_RECONCILIATION | lus = valides + rejetés | KO, bloquant |
| C02_UNIQUE_EVENT_ID | `event_id` unique dans `processed/events` | KO |
| C03_DAILY_VOLUME | au moins 10 000 événements par jour lu (seuil de l'énoncé pour Docker, `--min-events-per-day`) | KO |
| C04_REF_* | chaque référentiel non vide, clé renseignée et unique | KO |
| C05_BUDGET_COVERAGE | chaque équipe-jour a un budget pour son année | WARN (186 équipe-jours de 2025 sans budget) |
| C06_QUALITY_GATE | taux de rejet ≤ 5 % (`--max-reject-ratio`) | KO : `processed` n'est pas mis à jour, code retour 2 |

Statut du run : `SUCCESS`, `SUCCESS_WITH_WARNINGS` ou `FAILED`. Sur le jeu
fourni : `SUCCESS_WITH_WARNINGS` (0 rejet, alertes W04, W05 et C05).

Contrôles complémentaires faits par les scripts shell, historisés dans
`audit/hive_checks` :

- nombre de fichiers et d'octets local = HDFS après chargement ;
- nombre de partitions Hive = nombre de dossiers HDFS, pour chaque table partitionnée ;
- nombre de lignes HBase = nombre de lignes des fichiers TSV chargés.

## Preuve que les règles fonctionnent

Le jeu fourni ne contient aucune ligne invalide (vérifié : 900 000 lignes,
0 rejet). Pour prouver les règles, `spark/tests/make_test_datalake.py` construit
un Data Lake de test de 2 jours dans lequel on injecte 11 lignes piégées.
Résultat obtenu :

| Ligne injectée | Règle obtenue |
|---|---|
| `app_id` vide | R02_MISSING:app_id |
| `response_time_ms = abc` | R03_BAD_TYPE:response_time_ms |
| `event_ts = 15/01/2026 10:00` | R03_BAD_TYPE:event_ts |
| `status_code = 999` | R04_OUT_OF_DOMAIN:status_code |
| `severity = FATAL` | R04_OUT_OF_DOMAIN:severity |
| `response_time_ms = -12` | R04_OUT_OF_DOMAIN:response_time_ms |
| `app_id = ghost-app` | R05_UNKNOWN_APP |
| `event_date = 2026-01-14` dans le dossier du 15 | R06_DATE_INCOHERENT |
| copie exacte d'une ligne existante | R07_DUPLICATE_EVENT_ID |
| ligne de 6 colonnes | R01_MALFORMED_ROW (+ R02, R03...) |
| `team_id = team_unknown` | alerte W01, ligne conservée |

Bilan : 4 011 lignes lues, 4 001 valides, 10 rejetées. Avec
`--max-reject-ratio 0.001`, le même jeu fait échouer le quality gate
(code retour 2) et `processed` n'est pas créé.

## Calibrage des détecteurs d'incidents

Mesures sur la production, par application et par heure (environ 26
événements par fenêtre) : taux de 5xx médian 7,5 %, p99 23 % ; part hors SLA
médiane 29 %, p99 52 %. Les seuils retenus sont donc au-delà du p99 :

| Détecteur | Seuil | Incidents détectés |
|---|---|---|
| ERROR_BURST | 5xx ≥ 25 % sur 1 h, au moins 15 événements | 156 (36 CRITICAL) |
| SLA_DEGRADATION | hors SLA ≥ 55 % sur 1 h, au moins 15 événements | 156 |
| DEPENDENCY_OUTAGE | ≥ 6 erreurs DEPENDENCY_DOWN pour une même dépendance sur 1 h | 22 |

Sévérité : CRITICAL si l'application est `critical` ou si le taux de 5xx
dépasse 35 %. Le minimum de 15 événements évite de déclarer un incident sur
une heure creuse (2 erreurs sur 4 requêtes = 50 %, sans signification).

## Expliquer une exécution après coup

```bash
# 1. quels runs, avec quel statut ?
beeline ... -e "SELECT run_id, status, input_events, rejected_events, incidents FROM dora_hadoop.audit_runs"
# 2. pourquoi ce statut ?
beeline ... -e "SELECT check_id, status, failed_count, details FROM dora_hadoop.audit_quality_checks WHERE run_id='run_...'"
# 3. détail complet : paramètres, durées par étape, fichiers produits
hdfs dfs -cat /user/hadoop/datalake/audit/run_summaries/run_....json
# 4. quelles lignes ont été écartées et pourquoi ?
beeline ... -e "SELECT first_reject_rule, COUNT(*) FROM dora_hadoop.audit_rejected_events GROUP BY first_reject_rule"
```
