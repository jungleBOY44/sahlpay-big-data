"""
Partie 5 — Vérifications batch : table Delta Gold, DESCRIBE HISTORY, offsets du checkpoint,
et preuve « ni perte ni doublon » après arrêt / redémarrage du pipeline.

À lancer pipeline ARRÊTÉ (avant le redémarrage, puis après le second arrêt) :
  docker compose exec jupyter spark-submit /home/work/jobs/part5_verify.py --label avant
  docker compose exec jupyter spark-submit /home/work/jobs/part5_verify.py --label apres
"""
import argparse
import json

from pyspark.sql import functions as F

from common import CHECKPOINTS, GOLD, KAFKA_BOOTSTRAP, SILVER, TOPIC, TX_SCHEMA, get_spark, path_exists, save_json

ap = argparse.ArgumentParser()
ap.add_argument("--label", default="check")
args = ap.parse_args()

spark = get_spark("SahlPay-P5-Verify")
sc = spark.sparkContext
out = {"label": args.label}

KPI_PATH = f"{GOLD}/kpi_city_10min"
SILVER_PATH = f"{SILVER}/transactions_clean"
CKPT = f"{CHECKPOINTS}/silver_transactions_clean"

# ----------------------------------------------------------------------------- Gold Delta
if path_exists(spark, KPI_PATH + "/_delta_log"):
    kpi = spark.read.format("delta").load(KPI_PATH)
    print("=== Gold kpi_city_10min (10 dernières fenêtres) ===")
    kpi.orderBy(F.desc("window_start"), "city").show(10, truncate=False)
    print("=== DESCRIBE HISTORY ===")
    hist = spark.sql(f"DESCRIBE HISTORY delta.`{KPI_PATH}`")
    hist.select("version", "timestamp", "operation", "operationMetrics").show(15, truncate=80)
    out["gold_versions"] = hist.count()
    out["gold_rows"] = kpi.count()
    out["gold_sum_nb_events"] = kpi.agg(F.sum("nb_events")).first()[0]


# ----------------------------------------------------------------------------- checkpoint
def ls_names(path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(sc._jsc.hadoopConfiguration())
    return [s.getPath().getName() for s in fs.listStatus(p)] if fs.exists(p) else []

commits = sorted(int(n) for n in ls_names(f"{CKPT}/commits") if n.isdigit())
if not commits:
    raise SystemExit("Aucun micro-batch validé dans le checkpoint Silver : lancer part5_pipeline.py d'abord.")
last = commits[-1]
offset_lines = sc.textFile(f"{CKPT}/offsets/{last}").collect()
print(f"=== checkpoints/silver_transactions_clean/offsets/{last} ===")
print("\n".join(offset_lines))
end_offsets = json.loads(offset_lines[-1])
out["last_committed_batch"] = last
out["kafka_end_offsets"] = end_offsets

# ----------------------------------------------------------------------------- Kafka (rejouable) vs Silver
kafka_events = (spark.read.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("subscribe", TOPIC)
                .option("startingOffsets", "earliest")
                .option("endingOffsets", json.dumps(end_offsets))
                .load()
                .select(F.col("timestamp").alias("kafka_ts"),
                        F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("e"))
                .select("e.tx_id", "e.status", "e.event_time", "kafka_ts"))
kafka_msgs = kafka_events.count()
kafka_distinct = (kafka_events.groupBy("tx_id", "status")
                  .agg(F.min("event_time").alias("event_time"), F.min("kafka_ts").alias("kafka_ts"))
                  .cache())
n_kafka_distinct = kafka_distinct.count()

silver = spark.read.parquet(SILVER_PATH)       # lit le journal _spark_metadata => fichiers validés uniquement
n_silver = silver.count()
n_silver_distinct = silver.select("tx_id", "status").distinct().count()

missing = kafka_distinct.join(silver.select("tx_id", "status"), ["tx_id", "status"], "left_anti") \
    .withColumn("lag_s", F.col("kafka_ts").cast("long") - F.col("event_time").cast("long"))
n_missing = missing.count()
n_missing_late = missing.filter("lag_s > 600").count()      # écartés par le watermark (attendu)
n_lost = n_missing - n_missing_late

out.update({
    "kafka_messages_until_checkpoint": kafka_msgs,
    "kafka_distinct_events": n_kafka_distinct,
    "kafka_duplicates_injected": kafka_msgs - n_kafka_distinct,
    "silver_rows": n_silver,
    "silver_duplicates": n_silver - n_silver_distinct,
    "missing_dropped_by_watermark_(>10min)": n_missing_late,
    "missing_unexplained_(perte)": n_lost,
})
if out.get("gold_sum_nb_events") is not None:
    out["gold_vs_silver_events_gap"] = n_silver - out["gold_sum_nb_events"]

print("\n=== Bilan exactly-once ===")
for k, v in out.items():
    if k not in ("kafka_end_offsets",):
        print(f"{k:42s}: {v}")
if n_lost == 0 and out["silver_duplicates"] == 0:
    print("OK : aucun doublon dans Silver, aucune perte (hors événements > 10 min de retard, écartés par conception).")
else:
    print("ATTENTION : écart détecté (vérifier que le pipeline était bien arrêté pendant la vérification).")
    missing.filter("lag_s <= 600").show(10, truncate=False)

save_json(f"part5_verify_{args.label}.json", out)
spark.stop()
