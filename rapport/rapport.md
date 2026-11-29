# Rapport — Plateforme Big Data SahlPay

*Écosystème Big Data 2 — 5ème année EMSI — Binôme : Haddi Laachir, Doae Malak Moumen*

> Brouillon : les passages `[CAPTURE …]` et `[À COMPLÉTER …]` sont à remplacer par vos captures et vos mesures
> (fichiers produits dans `results/`). Objectif : 10 pages maximum en PDF.

---

## 1. Mise en place du cluster et positionnement

**Déploiement.** `docker-compose.yml` démarre Kafka 3.8 (KRaft, sans ZooKeeper), un Spark Master, deux
Workers (2 cœurs / 2 Go chacun), un History Server, MinIO et JupyterLab. Toutes les briques Spark partagent
une même image (Spark 3.5.3, Java 17, Python 3.10), ce qui garantit la même version de Python côté driver
et côté executors. Le topic `transactions` (3 partitions) et le bucket `lake` sont créés par des conteneurs
d'initialisation (`kafka-init`, `mc`).

[CAPTURE Spark Master UI : 2 Workers ALIVE] [CAPTURE console MinIO : bucket lake]
[CAPTURE sortie part1 : version 3.5.3, master spark://spark-master:7077, appName, defaultParallelism = 4]

**Rôles dans notre déploiement.**
- **Driver** : le processus Python lancé dans le conteneur `jupyter` (notebook ou `spark-submit`). Il exécute
  le `main`, construit le DAG et le découpe en stages et en tâches, puis planifie ces tâches sur les executors.
  Il collecte aussi les résultats des actions (`collect`, `show`).
- **Cluster Manager** : le Spark Master standalone (`spark-master:7077`). Il connaît les ressources déclarées
  par les Workers et alloue aux applications des executors, dans la limite de `spark.cores.max`.
- **Workers / Executors** : chaque Worker lance pour l'application une JVM *executor* (1 cœur, 1 Go). Celle-ci
  exécute les tâches (avec des workers Python pour les lambdas et les UDF) et garde en mémoire les données mises en cache.
- **SparkContext / SparkSession** : le point d'entrée créé par le driver. Il se connecte au master, demande des
  executors et porte la configuration (S3A vers MinIO, Delta, event log). La `SparkSession` l'encapsule
  pour les API SQL, DataFrame et Streaming.

**Deux limites de MapReduce corrigées par Spark, appliquées à SahlPay.**
1. *Écritures disque entre chaque étape.* Un job MapReduce écrit sur HDFS entre chaque Map et chaque Reduce.
   Or nos traitements enchaînent plusieurs étapes : nettoyage, dédoublonnage, jointure avec les commerçants,
   agrégats par ville, puis algorithmes de graphe itératifs comme PageRank et les composantes connexes. Avec
   MapReduce, chaque étape et chaque itération relirait ses données sur disque. Spark garde les résultats
   intermédiaires en mémoire (`cache`) et optimise toute la chaîne d'un seul tenant (DAG, Catalyst).
2. *Batch uniquement.* MapReduce ne traite que des lots, avec une forte latence. Le tableau de bord conformité
   a besoin d'indicateurs en quasi temps réel (fenêtres de 10 minutes, taux de rejet). Spark réutilise le
   même moteur et la même API DataFrame en batch (Parties 2–3) et en streaming (Structured Streaming,
   Parties 4–5). Il fournit aussi GraphX et GraphFrames pour l'analyse de graphes (Partie 6), là où
   l'écosystème Hadoop demande un outil par usage.

## 2. SparkCore (RDD)

Chaîne : `textFile → flatMap(json.loads) → filter(COMPLETED) → map(tx_id) → reduceByKey (dédoublonnage) →
map(ville, montant) → reduceByKey / aggregateByKey`.

[À COMPLÉTER tableau : ville | total MAD | nb tx | moyenne — `results/part2_results.json`]
[À COMPLÉTER top 5 commerçants]

**Transformations et actions.** `textFile`, `flatMap`, `filter`, `map`, `reduceByKey`, `aggregateByKey`,
`mapValues` et `cache` sont des transformations *lazy* : elles ne font qu'enrichir le lineage.
`count`, `collect` et `takeOrdered` sont des actions : chacune soumet un job.

[CAPTURE DAG Spark UI du job `collect`] — **[À COMPLÉTER : nombre de stages]**. Chaque `reduceByKey` est une
dépendance *large* et crée une frontière de stage. Le premier stage regroupe la lecture, le parsing, le
filtre et le `map`, qui sont des dépendances étroites enchaînées en pipeline dans une même tâche.

**Shuffle.** `reduceByKey` combine d'abord localement les valeurs d'une même clé dans chaque partition
(*map-side combine*). Il écrit ensuite des fichiers de shuffle partitionnés par hash de la clé. Les tâches
du stage suivant récupèrent par le réseau les blocs de leur partition et finissent l'agrégation. C'est
l'étape la plus coûteuse (disque, réseau, sérialisation), et le pré-agrégat local la réduit fortement par
rapport à `groupByKey`.

**Tolérance aux pannes par le lineage.** Un RDD ne stocke pas ses données mais la recette pour les
recalculer (`toDebugString`). Si un executor tombe, le driver recalcule seulement les partitions perdues
en rejouant leurs transformations depuis la source (MinIO) ou depuis les sorties de shuffle encore
disponibles. Les données n'ont donc pas besoin d'être répliquées en mémoire.

## 3. Spark SQL et DataFrames

- Lecture avec `StructType` explicite : pas de passe d'inférence sur les 50 000 lignes, et des types garantis
  (`event_time` en timestamp, `amount_mad` en double).
- Total par ville en API DataFrame et en SQL : même résultat et même plan physique, car les deux passent par Catalyst.
- Jointure P2M × merchants → montant par catégorie et par ville. [À COMPLÉTER top 5]
- Silver écrit dans `lake/silver/transactions_history/city=…/` en Parquet. [CAPTURE MinIO]

**UDF vs `when/otherwise`.** [À COMPLÉTER temps médians `band_python_udf_median` / `band_when_otherwise_median`]
Une UDF Python est opaque pour Catalyst. Chaque ligne est sérialisée de la JVM vers un processus Python
(opérateur `BatchEvalPython` dans le plan), puis le résultat refait le chemin inverse. L'UDF empêche aussi
certaines optimisations comme le *predicate pushdown* et le *constant folding*. L'expression
`when/otherwise` est native : elle est compilée en bytecode JVM par le *whole-stage codegen* de Tungsten
et reste dans le format binaire interne, sans aucune sérialisation.

**explain(True) de la jointure** (`results/part3_explain_broadcast.txt`) :
- *Parsed / Analyzed Logical Plan* : l'arbre issu du code, avec les colonnes résolues et typées.
- *Optimized Logical Plan* : Catalyst pousse les filtres `status = 'COMPLETED'` et `type = 'P2M'` sous la
  jointure (au niveau du scan JSON), élague les colonnes inutiles et ajoute `isnotnull(payee_id)`.
- *Physical Plan* : **BroadcastHashJoin**, car `merchants` (~44 Ko) est sous `autoBroadcastJoinThreshold`
  (10 Mo). La petite table est diffusée à chaque executor et la grande n'est pas redistribuée. Avec le seuil
  à -1, Spark choisit un **SortMergeJoin** : deux `Exchange hashpartitioning` puis deux `Sort`.
  [À COMPLÉTER temps des deux variantes]

**RDD, DataFrame et Dataset.** [À COMPLÉTER : temps « total par ville » RDD vs DataFrame, `e2e_total_by_city_median`]

| | RDD | DataFrame | Dataset (Scala/Java) |
|---|---|---|---|
| Typage | objets Python/JVM, sans schéma | schéma connu à l'exécution (`Row`) | typé à la compilation (case classes) |
| Optimisation | aucune : le code s'exécute tel qu'écrit | Catalyst (plan logique) + Tungsten (codegen, mémoire hors tas) | Catalyst + Tungsten, mais les lambdas restent opaques |
| PySpark | lambdas exécutées dans des workers Python | exécution entièrement dans la JVM | non disponible |

L'écart mesuré vient surtout de trois choses. Le RDD PySpark désérialise chaque ligne JSON en Python. Il ne
peut pas élaguer les colonnes. Et il transporte des dictionnaires Python lors du shuffle. Le DataFrame lit
directement en format binaire, filtre avant le shuffle et génère du code compact.

## 4. Structured Streaming

**Modèle source → transformation → sink.** Le flux Kafka est vu comme une *table infinie* : chaque
message devient une nouvelle ligne `(key, value, topic, partition, offset, timestamp)`. On écrit la requête
comme sur une table statique (`from_json`, `groupBy`…). Spark l'exécute de façon incrémentale : à chaque
déclenchement, il ne traite que les nouvelles lignes et met à jour l'état des agrégats. Le *sink* reçoit
ensuite la table résultat selon le mode de sortie.

[CAPTURE console : plusieurs micro-batches successifs] [CAPTURE fichiers JSON dans bronze/transactions_raw/]

**Micro-batch ou continu.**
- `trigger(processingTime="10 seconds")` : toutes les 10 s, Spark lit les offsets disponibles, les traite
  en un petit job batch, puis valide. La latence est de l'ordre de la seconde (au moins la durée du lot),
  avec l'exactly-once et toutes les opérations disponibles (agrégations, jointures, watermark).
- `trigger(continuous="1 second")` : des tâches longues lisent et écrivent les enregistrements au fil de
  l'eau, avec un checkpoint asynchrone toutes les secondes. La latence descend à environ 1 ms, mais la
  garantie n'est que *at-least-once* et seuls les `map`/`filter` sont supportés (pas d'agrégation).
  Ce mode est donc inutilisable pour nos KPI.

**Modes de sortie.** *append* n'émet que les nouvelles lignes définitives : flux brut, ou fenêtres closes
par le watermark. *update* émet les lignes du résultat modifiées depuis le dernier lot. *complete* réémet
toute la table résultat à chaque lot ; il est réservé aux agrégations et l'état n'est jamais purgé
(comptage ville × statut).

**Watermark de 10 min.** Le watermark vaut `max(event_time vu) − 10 min`. [À COMPLÉTER avec un extrait de
`results/part4_watermark_log_*.txt`, par exemple :] `EVENEMENT TARDIF TX-… event_time=12:00:03 recu=12:15:03
retard=900s`. À la réception, le watermark vaut environ `12:15 − 10 min = 12:05`. L'événement est
antérieur au watermark : l'agrégation fenêtrée l'ignore (`dropped_by_watermark` augmente), car la fenêtre
12:00–12:05 est déjà finalisée et son état purgé. Il reste présent en Bronze (flux brut sans watermark),
ce qui permet de l'auditer ou de le retraiter en batch. Un événement en retard de moins de 10 min est,
lui, encore intégré à sa fenêtre.

## 5. Pipeline de production Spark–Kafka

Chaîne : Kafka → `withWatermark(10 min)` + `dropDuplicatesWithinWatermark(tx_id, status)` → jointure
stream-static (broadcast) avec merchants → `amount_band` → **Silver** Parquet (`city`, `event_date`) →
lecture de Silver en flux → fenêtres → **Gold**.

- Tumbling 10 min par ville (événements, transactions validées, rejets, montant) → Delta
  `gold/kpi_city_10min` par `MERGE` dans `foreachBatch`.
- Sliding 10 min / 5 min : taux de rejet = REJECTED / (COMPLETED + REJECTED) → `gold/reject_rate_sliding`.
- Session (inactivité 5 min) par `device_id` : durée, nombre de transactions, nombre de comptes →
  `gold/device_sessions`. L'appareil partagé injecté y apparaît avec de nombreux comptes par session.

[CAPTURE DESCRIBE HISTORY] [CAPTURE mc ls --recursive local/lake/]

**Reprise après arrêt.** [CAPTURE `checkpoints/silver_transactions_clean/offsets/N`, par exemple
`{"transactions":{"0":…,"1":…,"2":…}}`] [CAPTURE log du 1er batch après redémarrage : `startOffset` égal à
l'`endOffset` du dernier batch validé] [CAPTURE `kafka-consumer-groups.sh --describe`]
[À COMPLÉTER tableau `results/part5_verify_avant.json` / `part5_verify_apres.json` : messages Kafka,
lignes Silver, doublons Silver = 0, pertes = 0]

Comparaison avec `kafka-consumer-groups.sh` : la source Kafka de Spark ne commite **pas** ses offsets dans
Kafka. Elle lit avec `assign()` des plages d'offsets décidées par le driver, et la référence est le
checkpoint. Les groupes `spark-kafka-source-…` n'affichent donc aucun offset. Pour la supervision, un
`StreamingQueryListener` recopie les offsets de fin de chaque batch Silver dans le groupe
`sahlpay-silver-monitor`. Pendant l'arrêt, son LAG augmente (le producteur continue), puis il revient à 0
après le rattrapage.

**Exactly-once de bout en bout.**
1. *Source rejouable* : Kafka conserve les messages, et Spark peut relire n'importe quelle plage d'offsets.
2. *Checkpoint (WAL)* : avant chaque batch, Spark écrit dans `offsets/N` la plage qu'il va traiter. Après
   réussite, il écrit `commits/N`. L'état des agrégats et du dédoublonnage est versionné dans `state/`. Au
   redémarrage, un batch présent dans `offsets` mais absent de `commits` est rejoué *avec exactement la même
   plage*.
3. *Sink idempotent ou transactionnel* : le sink fichier Parquet ne rend visibles que les fichiers inscrits
   dans `_spark_metadata/N`, et un batch rejoué ne s'ajoute pas deux fois. Delta est transactionnel (journal
   `_delta_log`), et notre `MERGE` sur `(window_start, city)` réécrit des valeurs absolues : rejouer un lot
   donne le même résultat.

Le sink **console** n'offre pas cette garantie. Il affiche immédiatement, sans journal ni transaction : un
batch rejoué après une panne est réaffiché, et on ne peut pas savoir ce qui avait déjà été « livré ».
C'est un sink *at-least-once*, réservé au débogage.

## 6. Analyse de graphes (GraphFrames et GraphX)

**Modèle.**

| Sommet | `id` | `type` | attributs |
|---|---|---|---|
| compte | `W-xxxxx` | wallet | — |
| appareil | `D-xxxxxx` | device | — |
| commerçant | `M-xxx` | merchant | name, city, category |

| Arête (`src → dst`) | source | attributs |
|---|---|---|
| `USES_DEVICE` (compte → appareil) | événements INITIATED | tx_count, total_amount |
| `PAYS` (compte → commerçant) | P2M COMPLETED | tx_count, total_amount |
| `TRANSFERS_TO` (compte → compte) | P2P COMPLETED | tx_count, total_amount |

Les arêtes orphelines sont exclues par semi-jointure sur les sommets, et un contrôle vérifie qu'il en reste 0.
[À COMPLÉTER nombres de sommets et d'arêtes par type — `results/part6_graphframes.json`]

**GraphFrames (PySpark).** [CAPTURE motif appareil partagé `(a)-[]->(d); (b)-[]->(d)`]
[CAPTURE cycles `(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)`], chaînes compte → compte → commerçant,
`inDegrees`/`outDegrees` et comptes collecteurs.

**GraphX (Scala).** Les sommets reçoivent un `VertexId` Long par `zipWithIndex` sur les identifiants triés.
On construit `Graph(verticesRDD, edgesRDD)`, puis on calcule sur le sous-graphe des transferts `degrees`,
`connectedComponents` et `pageRank(0.0001)`, et `connectedComponents` sur le graphe comptes–appareils.
[CAPTURE `results/part6_graphx_output.txt`]

**Comparaison.** [À COMPLÉTER : degrés identiques X/X, temps GraphX vs GraphFrames]

| | GraphFrames | GraphX |
|---|---|---|
| API | DataFrames, PySpark/Scala, motifs déclaratifs `find()` | RDD, Scala uniquement, Pregel/`aggregateMessages` |
| Identifiants | quelconques (chaînes) | `VertexId` Long obligatoire (mapping à construire) |
| Optimisation | Catalyst (les motifs deviennent des jointures) | aucune optimiseur, partitionnement d'arêtes |
| Usage ici | motifs, degrés | algorithmes itératifs (CC, PageRank) |

Les degrés sont identiques sur le sous-graphe des virements : c'est le même graphe calculé par deux API.
Les écarts de temps viennent du coût fixe des jointures Catalyst (GraphFrames) face aux itérations sur
RDD mises en cache (GraphX).

**Seuils et cas inhabituels** (`gold/graph_analysis/anomaly_type=…`) :

| Règle | Seuil | Justification |
|---|---|---|
| comptes par appareil | ≥ 5 | un téléphone familial partagé par 2 ou 3 comptes reste normal |
| comptes collecteurs | ≥ 20 émetteurs distincts **et** montant moyen ≤ 100 MAD | schéma de « mule » qui agrège de petits virements |
| composante comptes–appareils | ≥ 8 sommets | grappe d'identités liées par des appareils communs |
| cycle de virements | longueur 3 | aller-retour de fonds sans finalité économique apparente |

[À COMPLÉTER évaluation — `results/part6_anomalies.json` : scénarios retrouvés, faux positifs]
[CAPTURE `results/part6_suspicious_subgraph.png`]

**Interprétation et limites.** Un PageRank ou un degré élevé décrit une *position* dans le réseau, pas une
intention : un commerçant populaire ou un compte qui reçoit les remboursements d'une colocation aurait un
profil similaire. Ces cas alimentent une file d'investigation pour l'équipe conformité, pas un blocage
automatique. Le graphe est agrégé sur toute la période : il ne voit ni la vitesse des virements ni leur
ordre temporel (un cycle peut s'étaler sur plusieurs semaines). Les seuils sont calibrés sur des données
simulées. Enfin, la recherche de cycles ne couvre que la longueur 3.

**Versions** : Spark 3.5.3, Scala 2.12.18, Java 17, GraphFrames `0.8.3-spark3.5-s_2.12` (jar pré-installé,
équivalent `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 --repositories
https://repos.spark-packages.org`). Le code GraphX se lance par `scripts/run_graphx.sh`
(`spark-shell -i SahlPayGraphX.scala` puis `SahlPayGraphX.main`) ou, après `sbt package`, par `spark-submit --class SahlPayGraphX`.

## Conclusion

[À COMPLÉTER : débit mesuré (évts/s), latence par micro-batch, temps de requêtes, reprise après panne
validée, pistes : Schema Registry, alerting, déduplication côté producteur idempotent.]
