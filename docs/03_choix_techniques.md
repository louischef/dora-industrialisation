# 3. Choix techniques et justification

Synthèse des six décisions demandées par l'énoncé, puis les limites.

| Sujet | Décision | Justification courte |
|---|---|---|
| Schémas | lecture en STRING puis typage explicite colonne par colonne, 9 champs obligatoires | distinguer « absent » de « invalide », garder la valeur brute des rejets |
| Partitionnement | `events` par `event_date` ; agrégats, incidents et rejets par mois | les requêtes filtrent par date ; les petits jeux ne doivent pas produire des centaines de fichiers minuscules |
| Format de sortie | Parquet (snappy) | colonne, compressé, lu nativement par Hive 4 et Spark ; ORC écarté (incompatibilité ORC/protobuf signalée dans le TP 06 pour cette image Docker) |
| Qualité | 7 règles de rejet bloquantes, 7 alertes non bloquantes, quality gate à 5 % | une ligne rejetée est conservée et expliquée ; une incohérence de référentiel n'empêche pas l'analyse |
| Performance | 1 fichier par partition, 16 partitions de shuffle, référentiels diffusés (broadcast), lecture des seuls dossiers utiles | éviter les petits fichiers et les shuffles inutiles |
| Audit | `run_id`, résumé JSON, contrôles historisés, journal des runs, rejets, lignage dans chaque ligne | pouvoir répondre à « qu'a fait le traitement du ... ? » sans relancer |

## 1. Schémas

- Logs : 30 colonnes lues en STRING avec une colonne `_corrupt_record` (mode
  `PERMISSIVE`). Une ligne mal formée ne fait pas planter le job : elle est
  rejetée avec la règle R01.
- Référentiels : petits et maîtrisés, lus directement avec un schéma typé en
  mode `FAILFAST`. Un référentiel corrompu doit arrêter le run, car tous les
  enrichissements en dépendent. Leurs clés sont contrôlées (C04 : non vides et
  uniques).
- Le détail des types et des champs obligatoires est dans
  [02_modele_donnees.md](02_modele_donnees.md).

## 2. Partitionnement

**Événements : `event_date`.**

- Toutes les requêtes métier filtrent sur une période (jour, semaine, mois).
  Avec ce partitionnement, Hive et Spark ne lisent que les dossiers concernés
  (démonstration dans `hive/11_partitions_demo.hql`).
- Partitionner aussi par `app_id` a été écarté : 90 jours × 12 applications =
  1 080 dossiers d'environ 800 lignes (quelques dizaines de Ko chacun). Trop de
  petits fichiers pour le NameNode, trop de tâches pour Spark.
- Le filtre par application reste efficace : les données sont triées par
  `app_id` puis `event_ts` dans chaque fichier, donc les statistiques min/max
  Parquet permettent de sauter les blocs inutiles.

**Agrégats, incidents, rejets : `event_month` (ou `source_month`).**

Ces jeux font quelques Ko par jour. Un partitionnement journalier créerait
90 fichiers minuscules par table. Le mois donne 3 fichiers par table et suffit
puisque ces tables sont petites et que `event_date` reste une colonne
filtrable.

**Unité de retraitement : le mois.** Comme les agrégats sont partitionnés par
mois, le job retraite toujours des mois entiers (`--months 2026-02`) : il
supprime puis réécrit toutes les partitions concernées. On n'utilise pas
seulement l'overwrite dynamique de Spark, car il ne supprime pas une partition
devenue vide (par exemple un mois sans rejet), ce qui laisserait des données
périmées.

## 3. Format de sortie : Parquet

| Critère | CSV (raw) | Parquet (processed) |
|---|---|---|
| Volume (jeu Docker) | 294 Mo | 83 Mo pour `events`, avec 20 colonnes de plus |
| Lecture d'une colonne | toute la ligne est lue | seule la colonne est lue |
| Types | aucun | conservés dans le fichier |
| Statistiques min/max | non | oui, par bloc |

Hive lit les colonnes Parquet par nom, ce qui rend les tables robustes à un
changement d'ordre des colonnes.

## 4. Qualité

Détail dans [04_qualite_audit.md](04_qualite_audit.md). Principe :

- **rejet** si la ligne est inexploitable (illisible, champ obligatoire absent,
  type invalide, valeur hors domaine, application inconnue, date incohérente,
  doublon) ;
- **alerte** si la ligne est exploitable mais incohérente avec un référentiel :
  on la garde, on la marque (`dq_warnings`) et on la compte ;
- **quality gate** : au-delà de 5 % de rejets, le run est en échec (code 2) et
  la zone `processed` n'est pas modifiée. Les rejets et l'audit sont tout de
  même écrits, pour pouvoir analyser l'échec.

## 5. Performance

| Mesure | Effet |
|---|---|
| Lecture des seuls dossiers `day=` des mois demandés (liste via l'API FileSystem) | pas de scan complet de `raw` lors d'un retraitement |
| `spark.sql.shuffle.partitions = 16` (200 par défaut) + AQE | 900 000 lignes ne justifient pas 200 tâches de quelques Ko |
| `repartition(event_date)` avant écriture | 1 fichier par partition : 90 fichiers pour `events`, 3 par table d'agrégats |
| `broadcast` des 6 référentiels (moins de 50 lignes chacun) | jointures sans shuffle des événements |
| `persist(MEMORY_AND_DISK)` des événements classés et enrichis | réutilisés par plusieurs agrégations sans relire le CSV |
| Pas de UDF Python | tout reste dans le moteur JVM (pas de sérialisation Python) |
| Nombre de fichiers et volume mesurés après chaque écriture | visibles dans le résumé du run (`outputs`) |

Mesure dans le conteneur du cours (YARN, 1 exécuteur de 768 Mo et 2 cœurs) :
55 secondes pour 900 000 événements, dont 14,5 s pour l'écriture des
événements et 11,6 s pour les contrôles qualité. Répartition par étape dans
`results/last_run_summary.json` (`step_timings_s`).

Taille des fichiers : environ 0,9 Mo par jour avec le jeu Docker
(10 000 événements/jour), environ 4,5 Mo avec le jeu cluster (50 000/jour).
C'est loin de la taille de bloc HDFS (128 Mo). Le choix est assumé parce que
la partition journalière correspond aux filtres et au retraitement. À plus
grande échelle, on garderait la partition journalière et on compacterait
régulièrement ; si les volumes restaient faibles, on passerait à une partition
mensuelle avec tri par date.

## 6. Audit

| Trace | Emplacement | Répond à |
|---|---|---|
| Résumé JSON du run | `audit/run_summaries/<run_id>.json` | paramètres, volumes, durées par étape, contrôles, fichiers produits |
| Journal des runs | `audit/runs` (table `audit_runs`) | historique des exécutions et de leur statut |
| Contrôles qualité | `audit/quality_checks` (table `audit_quality_checks`) | quel contrôle a échoué, combien de lignes, quel seuil |
| Rejets | `audit/rejected_events` | quelles lignes, quelles valeurs reçues, quelles règles, quel fichier source |
| Lignage par ligne | `events.source_file`, `run_id`, `ingestion_ts` ; `incidents.events_hdfs_path`, `sample_request_ids` | d'où vient cette donnée, quel run l'a produite |
| Contrôles shell | `audit/hive_checks` | chargement HDFS complet, partitions Hive alignées sur HDFS, comptes HBase |

## Limites et évolutions

| Limite | Conséquence | Évolution possible |
|---|---|---|
| Référentiel `deployments` non historisé | 48 % des événements pointent vers un déploiement daté après eux (alerte W04) | historiser le référentiel (dates de début et fin de validité) |
| Budget 2025 absent | coût par événement inconnu pour décembre 2025 (C05) | demander le référentiel 2025 |
| Seuils d'incident fixes, calibrés sur 3 mois synthétiques | sur des données réelles il faudrait une référence par application et par heure | seuils glissants (moyenne + 3 écarts-types sur 4 semaines) |
| Unité de retraitement = mois | rejouer un seul jour recalcule le mois entier | acceptable aux volumes actuels (environ 1 min par mois) |
| Docker : `hadoop` est super-utilisateur HDFS | le `chmod` de `raw` n'est pas bloquant dans le conteneur | effectif sur le cluster |
| Timestamps stockés en UTC | affichage décalé si une session est dans un autre fuseau | fixer `spark.sql.session.timeZone=UTC` côté lecture |
| Hive sur MapReduce dans Docker | requêtes de 20 s à 1 min | Tez ou Spark comme moteur Hive sur un vrai cluster |
