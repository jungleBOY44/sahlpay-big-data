"""
Partie 5 — Pipeline de production Spark–Kafka (Bronze -> Silver -> Gold).

Lancement :
  docker compose exec jupyter spark-submit /home/work/jobs/part5_pipeline.py [--console] [--duration N]

Requêtes (chacune avec son checkpoint sous lake/checkpoints/) :
  p5_silver          Kafka -> parsing -> watermark 10 min + dédoublonnage (tx_id, status)
                     -> jointure stream-static merchants -> amount_band
                     -> Parquet lake/silver/transactions_clean/ (partitionné city, event_date)
  p5_gold_tumbling   Silver (file stream) -> fenêtre tumbling 10 min par ville
                     -> Delta lake/gold/kpi_city_10min/ (MERGE idempotent dans foreachBatch)
  p5_gold_sliding    Silver -> fenêtre sliding 10 min / 5 min par ville : taux de rejet -> Parquet
  p5_gold_sessions   Silver -> session_window (inactivité 5 min) par device_id -> Parquet

Reprise après panne : arrêter (Ctrl+C), attendre, relancer la même commande ;
chaque requête repart du dernier offset validé dans son checkpoint.
"""
import argparse
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from common import (CHECKPOINTS, GOLD, KAFKA_BOOTSTRAP, SILVER, TOPIC, TX_SCHEMA, amount_band_col,
                    get_spark, path_exists, read_merchants)

ap = argparse.ArgumentParser()
ap.add_argument("--console", action="store_true", help="ajoute des sinks console (démo/captures)")
ap.add_argument("--duration", type=int, default=0)
ap.add_argument("--starting-offsets", default="earliest", help="utilisé uniquement au 1er lancement (sans checkpoint)")
ap.add_argument("--monitor-group", default="sahlpay-silver-monitor",
                help="consumer group Kafka où l'on recopie les offsets validés (visible avec kafka-consumer-groups.sh)")
args = ap.parse_args()

spark = get_spark("SahlPay-P5-Pipeline")

SILVER_PATH = f"{SILVER}/transactions_clean"
KPI_PATH = f"{GOLD}/kpi_city_10min"

# ============================================================================ 1-3. Silver
kafka_df = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", 20000)
            .option("groupIdPrefix", "sahlpay-p5")
            .load())

events = (kafka_df
          .select(F.col("timestamp").alias("kafka_ts"),
                  F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("e"))
          .select("e.*", "kafka_ts")
          .filter(F.col("tx_id").isNotNull() & F.col("event_time").isNotNull()))

# Dédoublonnage combiné au watermark : dropDuplicatesWithinWatermark (Spark >= 3.5) supprime les
# événements de même (tx_id, status) arrivant dans l'intervalle du watermark, et purge l'état au-delà.
# (dropDuplicates(["tx_id", "status"]) seul garderait un état non borné, car event_time n'est pas une clé.)
deduped = (events
           .withWatermark("event_time", "10 minutes")
           .dropDuplicatesWithinWatermark(["tx_id", "status"]))

# Jointure stream-static : le référentiel merchants (300 lignes) est diffusé (broadcast) aux executors
merchants = F.broadcast(read_merchants(spark).select(
    F.col("merchant_id"), F.col("name").alias("merchant_name"),
    F.col("category").alias("merchant_category"), F.col("city").alias("merchant_city"),
    "latitude", "longitude"))

silver = (deduped
          .join(merchants, deduped.payee_id == merchants.merchant_id, "left")   # P2P => colonnes merchant nulles
          .drop("merchant_id")
          .withColumn("amount_band", amount_band_col("amount_mad"))
          .withColumn("event_date", F.to_date("event_time")))

q_silver = (silver.writeStream.queryName("p5_silver")
            .format("parquet").outputMode("append")
            .option("path", SILVER_PATH)
            .option("checkpointLocation", f"{CHECKPOINTS}/silver_transactions_clean")
            .partitionBy("city", "event_date")
            .trigger(processingTime="20 seconds")
            .start())

# ============================================================================ 4. Fenêtrage (lecture de Silver en flux)
SILVER_SCHEMA = StructType(
    [f for f in TX_SCHEMA.fields if f.name != "city"] + [
        StructField("kafka_ts", TX_SCHEMA["event_time"].dataType),
        StructField("merchant_name", StringType()), StructField("merchant_category", StringType()),
        StructField("merchant_city", StringType()), StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()), StructField("amount_band", StringType()),
        StructField("city", StringType()), StructField("event_date", DateType()),   # colonnes de partition
    ])

# Attendre que Silver ait validé au moins un lot (le file source lit le journal _spark_metadata du sink)
while not path_exists(spark, SILVER_PATH + "/_spark_metadata"):
    if not q_silver.isActive:
        raise RuntimeError(f"la requête Silver s'est arrêtée : {q_silver.exception()}")
    print("En attente du premier lot Silver ...", flush=True)
    time.sleep(10)

silver_stream = (spark.readStream.schema(SILVER_SCHEMA)
                 .option("maxFilesPerTrigger", 200)
                 .parquet(SILVER_PATH)
                 .withWatermark("event_time", "10 minutes"))

is_completed = F.col("status") == "COMPLETED"
is_rejected = F.col("status") == "REJECTED"

# --- tumbling 10 min : nombre de transactions et montant total, par ville -> Delta (Gold)
tumbling = (silver_stream
            .groupBy(F.window("event_time", "10 minutes"), "city")
            .agg(F.count("*").alias("nb_events"),
                 F.sum(is_completed.cast("int")).alias("nb_completed"),
                 F.sum(is_rejected.cast("int")).alias("nb_rejected"),
                 F.round(F.sum(F.when(is_completed, F.col("amount_mad")).otherwise(0.0)), 2).alias("montant_total_mad"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "city", "nb_events", "nb_completed", "nb_rejected", "montant_total_mad"))


def upsert_kpi(batch_df, batch_id):
    """Sink Gold idempotent : MERGE sur (window_start, city) avec les valeurs complètes de la fenêtre.
    Rejouer un micro-batch après une panne réécrit les mêmes valeurs => pas de double comptage."""
    from delta.tables import DeltaTable
    batch_df = (batch_df.withColumn("updated_at", F.current_timestamp())
                .withColumn("batch_id", F.lit(batch_id).cast("long"))
                .persist())
    if not DeltaTable.isDeltaTable(spark, KPI_PATH):
        batch_df.write.format("delta").mode("overwrite").save(KPI_PATH)
    else:
        (DeltaTable.forPath(spark, KPI_PATH).alias("t")
            .merge(batch_df.alias("s"), "t.window_start = s.window_start AND t.city = s.city")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    if args.console:
        print(f"--- Gold KPI tumbling, batch {batch_id} : {batch_df.count()} fenêtres mises à jour")
        batch_df.orderBy("window_start", "city").show(20, truncate=False)
    batch_df.unpersist()


q_tumbling = (tumbling.writeStream.queryName("p5_gold_tumbling")
              .outputMode("update")
              .foreachBatch(upsert_kpi)
              .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_10min")
              .trigger(processingTime="30 seconds")
              .start())

# --- sliding 10 min / 5 min : taux de rejet = REJECTED / (COMPLETED + REJECTED) par ville
sliding = (silver_stream
           .filter(is_completed | is_rejected)
           .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.sum(is_rejected.cast("int")).alias("nb_rejected"), F.count("*").alias("nb_finalized"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "city",
                   "nb_rejected", "nb_finalized",
                   F.round(F.col("nb_rejected") / F.col("nb_finalized"), 4).alias("reject_rate")))

q_sliding = (sliding.writeStream.queryName("p5_gold_sliding")
             .format("parquet").outputMode("append")      # fenêtre émise une fois close par le watermark
             .option("path", f"{GOLD}/reject_rate_sliding")
             .option("checkpointLocation", f"{CHECKPOINTS}/gold_reject_rate_sliding")
             .trigger(processingTime="30 seconds")
             .start())

# --- session window (inactivité 5 min) par device_id
sessions = (silver_stream
            .groupBy(F.session_window("event_time", "5 minutes"), "device_id")
            .agg(F.count("*").alias("nb_events"),
                 F.approx_count_distinct("tx_id").alias("nb_transactions"),
                 F.approx_count_distinct("payer_wallet").alias("nb_wallets"),
                 F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"))
            .select("device_id",
                    F.col("session_window.start").alias("session_start"),
                    F.col("session_window.end").alias("session_end"),
                    (F.col("last_event").cast("long") - F.col("first_event").cast("long")).alias("duree_activite_s"),
                    (F.col("session_window.end").cast("long") - F.col("session_window.start").cast("long")).alias("duree_session_s"),
                    "nb_events", "nb_transactions", "nb_wallets"))

q_sessions = (sessions.writeStream.queryName("p5_gold_sessions")
              .format("parquet").outputMode("append")
              .option("path", f"{GOLD}/device_sessions")
              .option("checkpointLocation", f"{CHECKPOINTS}/gold_device_sessions")
              .trigger(processingTime="30 seconds")
              .start())

queries = [q_silver, q_tumbling, q_sliding, q_sessions]

if args.console:   # versions console en mode update (affichage immédiat, pas de garantie exactly-once)
    for name, df in [("p5_console_sliding", sliding), ("p5_console_sessions", sessions)]:
        queries.append(df.writeStream.queryName(name).format("console").outputMode(
            "update" if name.endswith("sliding") else "append")
            .option("truncate", False).option("numRows", 20).trigger(processingTime="30 seconds").start())


# ============================================================================ 6. Offsets -> consumer group de suivi
class OffsetMirror(StreamingQueryListener):
    """Spark ne valide (commit) pas ses offsets dans Kafka : la vérité est dans le checkpoint.
    Pour la supervision, on recopie les offsets de fin de chaque micro-batch Silver terminé dans un
    consumer group Kafka => kafka-consumer-groups.sh --describe affiche le lag."""

    def __init__(self, group):
        from kafka import KafkaConsumer
        self.consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=group, enable_auto_commit=False)

    def onQueryStarted(self, event):
        print(f"[listener] démarrage {event.name} id={event.id} runId={event.runId}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        if p.name != "p5_silver" or not p.sources:
            return
        from kafka import TopicPartition
        from kafka.structs import OffsetAndMetadata
        end = json.loads(p.sources[0].endOffset)
        offsets = {TopicPartition(t, int(part)): OffsetAndMetadata(off, None)
                   for t, parts in end.items() for part, off in parts.items()}
        try:
            self.consumer.commit(offsets)
        except Exception as exc:          # la supervision ne doit jamais casser le pipeline
            print(f"[listener] commit offsets impossible : {exc}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] arrêt requête id={event.id} exception={event.exception}", flush=True)


try:
    spark.streams.addListener(OffsetMirror(args.monitor_group))
except Exception as exc:
    print(f"[listener] désactivé : {exc}")


# ============================================================================ suivi
def report():
    for q in queries:
        p = q.lastProgress
        if not p:
            continue
        src = p["sources"][0] if p["sources"] else {}
        line = (f"[progress] {q.name:20s} batch={p['batchId']:<4} rows={p['numInputRows']:<6} "
                f"proc/s={p.get('processedRowsPerSecond', 0):7.1f} "
                f"latence_batch_ms={p['durationMs'].get('triggerExecution', 0)}")
        if "watermark" in p.get("eventTime", {}):
            line += f" watermark={p['eventTime']['watermark']}"
        if q.name == "p5_silver":
            line += f"\n           offsets {src.get('startOffset')} -> {src.get('endOffset')}"
            for so in p.get("stateOperators", []):
                line += f" | dedup_state={so['numRowsTotal']} dropped_late={so.get('numRowsDroppedByWatermark', 0)}"
        print(line, flush=True)


start = time.time()
try:
    while any(q.isActive for q in queries):
        time.sleep(20)
        report()
        if args.duration and time.time() - start > args.duration:
            break
except KeyboardInterrupt:
    print("Arrêt demandé : fin propre des requêtes (le checkpoint conserve les offsets validés)")
finally:
    for q in queries:
        q.stop()
    spark.stop()
