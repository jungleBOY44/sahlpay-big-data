# SahlPay — Plateforme Big Data pour un portefeuille mobile

Preuve de concept : suivi des paiements en temps réel et détection de structures inhabituelles avec
Apache Spark (SparkCore, Spark SQL, Structured Streaming), Kafka, Delta Lake, GraphFrames et GraphX.

```
producer.py ──> Kafka (topic transactions, 3 partitions) ──> Spark Structured Streaming ──> MinIO (lake/)
                                                                    bronze/ ─> silver/ ─> gold/ (Delta)
                                                                                     └──> GraphFrames / GraphX ─> gold/graph_analysis/
```

## Versions

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17, Python 3.10) | image `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` |
| Kafka | 3.8.0, mode KRaft | image `apache/kafka:3.8.0` |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.3` + `kafka-clients:3.4.1` | |
| Delta Lake | `delta-spark_2.12:3.2.0` | compatible Spark 3.5.x |
| S3A | `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` | même version Hadoop que Spark 3.5.3 |
| GraphFrames | `0.8.3-spark3.5-s_2.12` | dépôt https://repos.spark-packages.org |
| GraphX | intégré à Spark 3.5.3 (Scala 2.12.18) | lancé via `spark-shell -i` |
| MinIO | `bitnamilegacy/minio:2025.4.22`, client `bitnamilegacy/minio-client:2025.4.16` | les images officielles `minio/minio` ne sont plus distribuées publiquement |
| Python (hôte, optionnel) | ≥ 3.9 + `kafka-python==2.0.2` | uniquement pour lancer `producer.py` hors conteneur |

Tous les jars sont **pré-téléchargés dans l'image** (`docker/spark/Dockerfile`) : aucun `--packages` au
démarrage. L'équivalent en ligne de commande serait :

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,graphframes:graphframes:0.8.3-spark3.5-s_2.12 \
             --repositories https://repos.spark-packages.org ...
```

Le module Python `graphframes` est lu directement dans le jar (ajouté au `PYTHONPATH` de l'image).

## Arborescence

```
docker-compose.yml          Kafka, kafka-init, MinIO, mc, Spark master + 2 workers, History Server, Jupyter
docker/spark/               Image Spark commune (jars, dépendances Python, spark-defaults.conf)
producer/producer.py        Générateur (modes merchants | file | kafka)
data/merchants.json         Référentiel des 300 commerçants (généré avec --mode merchants, seed 42)
data/fraud_ground_truth.json  Scénarios de fraude injectés (pour mesurer rappel / faux positifs)
jobs/common.py              SparkSession, schémas explicites, chemins du lake
jobs/part1_cluster.py       Partie 1 : cluster, SparkContext
jobs/part2_rdd.py           Partie 2 : RDD, reduceByKey/aggregateByKey, lineage
jobs/part3_sql.py           Partie 3 : DataFrame/SQL, jointure, UDF vs when, Parquet, explain(True)
jobs/part4_streaming.py     Partie 4 : Kafka -> Structured Streaming, console, Bronze, watermark
jobs/part5_pipeline.py      Partie 5 : dédoublonnage, Silver, fenêtres tumbling/sliding/session, Gold Delta
jobs/part5_verify.py        Partie 5 : DESCRIBE HISTORY, offsets du checkpoint, preuve ni perte ni doublon
jobs/part6_graphframes.py   Partie 6 : graphe, contrôles, motifs find(), degrés, export Parquet
graphx/src/main/scala/SahlPayGraphX.scala  Partie 6 : GraphX (degrees, connectedComponents, pageRank)
jobs/part6_anomalies.py     Partie 6 : comparaison, seuils, cas suspects, exports, visualisation
scripts/*.sh                Raccourcis (upload, mc ls, offsets, consumer groups, GraphX)
results/                    Sorties texte/JSON/PNG pour le rapport (montées depuis les conteneurs)
```

Les fichiers `jobs/part*.py` sont au format « percent » (`# %%`) : ils s'exécutent avec `spark-submit`
**et** s'ouvrent comme notebooks dans JupyterLab (clic droit > *Open With* > *Notebook*, grâce à jupytext).

## Démarrage

Prérequis : Docker Desktop (8 Go de RAM alloués conseillés). Les scripts `scripts/*.sh` se lancent depuis Git Bash.

```bash
docker compose build                 # ~5 min la première fois (téléchargement des jars)
docker compose up -d
docker compose ps                    # kafka-init et mc doivent être "Exited (0)"
docker compose logs kafka-init mc    # topic transactions (3 partitions) + bucket lake + merchants.json
```

| Interface | URL |
|---|---|
| Spark Master (2 workers ALIVE) | http://localhost:8080 |
| Spark UI de l'application en cours | http://localhost:4040 |
| Spark History Server (DAG après exécution) | http://localhost:18080 |
| Console MinIO (minioadmin / minioadmin123) | http://localhost:9001 |
| JupyterLab | http://localhost:8888 |

Pour exécuter un job : `docker compose exec jupyter spark-submit /home/work/jobs/<fichier>.py`

> **Windows / Git Bash** : Git Bash réécrit les chemins `/home/...` en `C:/Program Files/Git/home/...`.
> Lancer les commandes `docker compose exec ...` depuis **PowerShell**, ou les préfixer par
> `MSYS_NO_PATHCONV=1` sous Git Bash. Les scripts `scripts/*.sh` le font déjà.

## Exécution partie par partie

### Partie 1 — Cluster
```bash
docker compose exec jupyter spark-submit /home/work/jobs/part1_cluster.py
```
Affiche la version, le master, l'appName, `sc.defaultParallelism` (4 = 2 workers × 2 cœurs) et les hôtes des executors.

### Partie 2 — RDD
```bash
python producer/producer.py --mode file --n 50000       # ou : docker compose exec jupyter python producer/producer.py --mode file --n 50000
bash scripts/upload_history.sh                           # -> lake/bronze/history/
docker compose exec jupyter spark-submit /home/work/jobs/part2_rdd.py
```
DAG : http://localhost:18080 > application *SahlPay-P2-RDD* > job `collect` > *DAG Visualization*.

### Partie 3 — DataFrames / SQL
```bash
docker compose exec jupyter spark-submit /home/work/jobs/part3_sql.py
```
Sorties : `results/part3_explain_broadcast.txt`, `results/part3_explain_sortmerge.txt`, temps RDD vs DataFrame.

### Partie 4 — Structured Streaming
Terminal 1 (producteur, 20 évts/s, un événement exactement 15 min en retard toutes les 60 s) :
```bash
docker compose exec jupyter python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --late-demo-every 60
```
Terminal 2 :
```bash
docker compose exec jupyter spark-submit /home/work/jobs/part4_streaming.py                        # toutes les requêtes
docker compose exec jupyter spark-submit /home/work/jobs/part4_streaming.py --queries console       # capture plus lisible
docker compose exec jupyter spark-submit /home/work/jobs/part4_streaming.py --queries counts,watermark
```
Les lignes `EVENEMENT TARDIF ...` et `dropped_by_watermark=...` illustrent le sort d'un événement arrivant
avec 15 min de retard (journal enregistré dans `results/part4_watermark_log_*.txt`).

### Partie 5 — Pipeline de production
```bash
docker compose exec jupyter spark-submit /home/work/jobs/part5_pipeline.py --console
```
Les fenêtres en mode *append* (sliding, session) ne sont émises qu'une fois closes par le watermark :
compter ~20 min de flux avant de voir les premières lignes dans `gold/reject_rate_sliding` et `gold/device_sessions`.
La table Delta `gold/kpi_city_10min` est mise à jour à chaque micro-batch (MERGE).

**Preuve de reprise (offsets / exactly-once)** :
```bash
# 1. pipeline lancé depuis quelques minutes -> Ctrl+C (le producteur continue)
docker compose exec jupyter spark-submit /home/work/jobs/part5_verify.py --label avant
bash scripts/show_checkpoint_offsets.sh        # contenu de checkpoints/silver_transactions_clean/offsets/N
bash scripts/consumer_groups.sh                # kafka-consumer-groups.sh --describe (LAG qui augmente)
# 2. attendre 2 minutes, puis relancer : le 1er batch repart de l'offset de fin du checkpoint
docker compose exec jupyter spark-submit /home/work/jobs/part5_pipeline.py
# 3. après rattrapage -> Ctrl+C, puis
docker compose exec jupyter spark-submit /home/work/jobs/part5_verify.py --label apres
bash scripts/consumer_groups.sh                # LAG revenu à ~0
```
`part5_verify.py` affiche `DESCRIBE HISTORY` de la table Delta, puis compare Kafka (rejoué jusqu'aux offsets du
checkpoint) et Silver : `silver_duplicates` doit valoir 0 et `missing_unexplained_(perte)` 0 (seuls manquent les
événements > 10 min de retard, écartés volontairement par le watermark).

Capture des couches du lake : `bash scripts/lake_ls.sh`

### Partie 6 — Graphes
```bash
docker compose exec jupyter spark-submit /home/work/jobs/part6_graphframes.py   # GraphFrames + export Parquet
bash scripts/run_graphx.sh                                                      # GraphX en Scala (spark-shell)
docker compose exec jupyter spark-submit /home/work/jobs/part6_anomalies.py     # comparaison, seuils, exports
```
Sorties : `lake/gold/graph_model/`, `lake/gold/graphx/`, `lake/gold/graph_analysis/anomaly_type=*/`,
`lake/gold/graph_metrics/`, `results/part6_*.json`, `results/part6_suspicious_subgraph.png`.

Variante GraphX empaquetée (si sbt est installé) :
```bash
cd graphx && sbt package
docker compose exec spark-master spark-submit --class SahlPayGraphX /opt/graphx/target/scala-2.12/sahlpay-graphx_2.12-1.0.jar
```

## Notes de conception

* **Une seule image Spark** pour master, workers, driver Jupyter et History Server : même Python et mêmes jars partout.
* `spark.cores.max=2` par application (modifiable via `SPARK_CORES_MAX`) : le pipeline streaming et un notebook peuvent tourner en même temps.
* Le dédoublonnage streaming utilise `dropDuplicatesWithinWatermark(["tx_id", "status"])` (Spark 3.5) : c'est le
  `dropDuplicates` combiné au watermark qui garde un état borné (avec `dropDuplicates(["tx_id","status"])` seul,
  l'état ne serait jamais purgé car `event_time` ne fait pas partie des clés).
* Les fenêtres sont calculées sur Silver lu en flux (`readStream.parquet`) : on agrège des données déjà dédoublonnées,
  et la chaîne Bronze → Silver → Gold reste rejouable couche par couche.
* Spark ne commite pas ses offsets dans Kafka (ils sont dans le checkpoint). Un `StreamingQueryListener` recopie les
  offsets de fin de chaque micro-batch Silver dans le groupe `sahlpay-silver-monitor`, uniquement pour la supervision.

## Tableau de bord conformité

Interface web qui lit la couche Gold directement dans MinIO (sans Spark ni PostgreSQL) et se rafraîchit toutes les 5 s :
KPI par fenêtre de 10 min (table Delta `kpi_city_10min`, lue en rejouant son `_delta_log`), taux de rejet par ville
(fenêtre sliding), appareils partagés (fenêtre session), alertes issues des graphes (`gold/graph_analysis`) et état des
requêtes Structured Streaming.

```bash
pip install pyarrow
python tableau_de_bord/server.py        # puis http://localhost:8501
```

## Livrables

| Dossier | Contenu |
|---|---|
| `rapport/final/` | rapport final PDF (10 pages) et sa source HTML |
| `presentation/` | présentation PPTX, version HTML 3D et vidéo de démonstration (garder le `.mp4` à côté du `.html`) |
| `soutenance/` | questions possibles, script oral et fiche d'explication (PDF) |

## Arrêt / remise à zéro

```bash
docker compose down            # arrêt (données conservées dans les volumes)
docker compose down -v         # arrêt + suppression des données Kafka et MinIO
```
