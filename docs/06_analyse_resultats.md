# 6. Indicateurs observés et interprétation

Chiffres obtenus sur le jeu Docker complet (1er décembre 2025 au 28 février
2026, 900 000 événements, 90 jours × 10 000). Ils se retrouvent avec les
requêtes de `hive/10_requetes_livrables.hql`.

## Volumétrie et qualité

| Indicateur | Valeur |
|---|---|
| Événements lus / valides / rejetés | 900 000 / 900 000 / 0 |
| Événements par jour | 10 000 chaque jour (C03 conforme) |
| Production / préproduction | 75 % / 25 % |
| Événements avec au moins une alerte qualité | 475 516 (52,8 %) |
| dont événement antérieur à son déploiement (W04) | 428 554 |
| dont erreur sans `error_code` (W05) | 89 761 |
| Volume CSV brut → Parquet | 294 Mo → 83 Mo |

Interprétation :

- **W04 est un défaut du référentiel, pas des logs.** Tous les déploiements
  sont datés du 5 au 20 janvier 2026. Résultat : 100 % des événements de
  décembre, 38 % de janvier et 0 % de février citent un déploiement « futur ».
  Le référentiel est une photo de l'état actuel, sans historique. Pour un
  audit DORA (« quelle version tournait au moment de l'incident ? »), il
  faudrait un référentiel historisé avec dates de validité.
- **W05** : la moitié des erreurs 4xx et 5xx n'ont pas de code. Les analyses
  par `error_code` ne couvrent donc que la moitié des erreurs : c'est une
  limite d'instrumentation à remonter aux équipes applicatives.
- **C05** : pas de budget 2025, le coût par événement de décembre est inconnu.

## Disponibilité et SLA (production)

| Application | Criticité | Objectif | Disponibilité | Hors SLA | p95 moyen / SLA |
|---|---|---|---:|---:|---:|
| ticketing-api | medium | 99,0 % | 91,60 % | 30,0 % | 2 906 / 900 ms |
| payment-api | critical | 99,5 % | 91,72 % | 29,6 % | 818 / 250 ms |
| billing-worker | high | 99,0 % | 91,92 % | 29,6 % | 1 610 / 500 ms |
| datalake-ingest | high | 99,0 % | 91,92 % | 30,1 % | 1 593 / 500 ms |
| risk-engine | critical | 99,5 % | 91,98 % | 30,0 % | 801 / 250 ms |
| ... | | | | | |
| mobile-backend | high | 99,0 % | 92,44 % | 30,2 % | 1 538 / 500 ms |

(tableau complet : requêtes Q2 et Q3a)

Interprétation :

- **Aucune application n'atteint son objectif de disponibilité, aucun jour.**
  Avec environ 8 % d'erreurs serveur, le budget d'erreur est consommé 8 fois
  (objectif 99 %) à 16 fois (objectif 99,5 %) chaque jour. Les applications
  critiques (`payment-api`, `risk-engine`, `auth-service`) ont le budget le plus
  serré, donc la plus forte consommation, à taux d'erreur égal.
- Environ 30 % des requêtes dépassent leur SLA, et le p95 vaut 3 fois le SLA
  pour toutes les applications : les SLA sont irréalistes par rapport au
  comportement mesuré, ou le service est sous-dimensionné.
- Les erreurs 5xx sont lentes : 2 438 ms en moyenne contre 492 ms pour les 2xx.
  Une partie des dépassements SLA vient donc des erreurs elles-mêmes
  (timeouts).
- Les indicateurs sont **stables d'un mois à l'autre** (disponibilité 92,00 %,
  92,09 %, 92,04 %) et identiques en prod et préprod. Il n'y a pas de tendance,
  ce qui est cohérent avec un jeu généré aléatoirement.

## Équipes et budget (2026)

| Équipe | Budget de run annuel | Coût de run pour 1 000 événements | Taux 5xx prod |
|---|---:|---:|---:|
| team_data | 610 000 € | 1 002 € | 7,9 % |
| team_risk | 520 000 € | 849 € | 8,0 % |
| team_payments | 420 000 € | 696 € | 8,2 % |
| team_identity | 360 000 € | 594 € | 7,8 % |
| team_mobile | 300 000 € | 492 € | 7,7 % |
| team_support | 180 000 € | 295 € | 8,1 % |

Les six équipes traitent le même volume et ont la même qualité de service.
Le coût par événement varie donc uniquement avec le budget : `team_data`
dépense 3,4 fois plus que `team_support` pour un service équivalent. Sur des
données réelles, c'est ce type d'écart qui justifie une revue budgétaire.
L'indicateur ne mesure que le volume de logs, pas la valeur métier des
traitements.

## Incidents détectés

| Type | Sévérité | Nombre |
|---|---|---:|
| ERROR_BURST | CRITICAL | 36 |
| ERROR_BURST | MAJOR | 120 |
| SLA_DEGRADATION | MAJOR | 33 |
| SLA_DEGRADATION | MINOR | 123 |
| DEPENDENCY_OUTAGE | MAJOR | 22 |
| **Total** | | **334** |

- `postgres` est la dépendance la plus souvent en panne (9 heures sur 22).
- 2 incidents DEPENDENCY_OUTAGE concernent la dépendance `none` : des appels
  sans dépendance qui échouent en DEPENDENCY_DOWN. C'est une incohérence de
  la donnée source, utile à signaler.
- Aucune stratégie de déploiement ne se distingue (taux 5xx de 7,9 % à 8,0 %
  pour blue_green, canary et rolling).

**Lecture critique** : les seuils sont placés au-delà du 99e centile de la
distribution horaire. Sur des données stationnaires et aléatoires, une partie
des alertes correspond donc à des fluctuations statistiques plutôt qu'à de
vrais incidents. Le mécanisme (fenêtre, seuil, volume minimal, sévérité,
identifiant stable, lien vers les événements) est ce qui compte ici. Sur des
données réelles, on calibrerait les seuils par application à partir d'un
historique.

## Ce que montre la démonstration partition / sans partition

Sur `raw_application_logs`, compter le 15 janvier :

- avec `WHERE year='2026' AND month='01' AND day='15'` : 1 dossier lu ;
- avec `WHERE event_date='2026-01-15'` : 90 dossiers lus pour le même résultat.

`EXPLAIN DEPENDENCY` le montre sans exécuter la requête : la liste des
partitions en entrée contient 1 partition dans le premier cas, 90 dans le
second. Même chose sur `events` : `WHERE event_date = ...` lit 1 partition,
`WHERE to_date(event_ts) = ...` en lit 90.

Temps mesurés dans le conteneur : 16,8 s avec le filtre de partition,
18,9 s sans. L'écart est faible parce que, sur Hive avec MapReduce, le
lancement du job (une quinzaine de secondes) domine et que chaque fichier ne
fait que 3,4 Mo. Le gain réel est le volume lu : 3,4 Mo au lieu de 294 Mo. Sur
le jeu du cluster (5 fois plus de données par jour) ou sur un an de données,
l'écart de temps deviendrait proportionnel au nombre de dossiers lus.

Point relevé pendant les tests : ce Hive compte la ligne d'en-tête du CSV
malgré `skip.header.line.count` (10 001 lignes au lieu de 10 000 pour un
jour). Les requêtes sur la zone raw filtrent donc `event_hour IS NOT NULL`
(l'en-tête donne `NULL` une fois converti en entier). La zone processed n'a
pas ce problème, puisque Spark lit l'en-tête correctement.
