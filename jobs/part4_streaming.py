"""
Partie 4 — Structured Streaming depuis Kafka.

Lancement (le producteur doit tourner : producer.py --mode kafka --rate 20 --late-demo-every 60) :
  docker compose exec jupyter spark-submit /home/work/jobs/part4_streaming.py
Options :
  --queries console,bronze,counts,watermark   requêtes à démarrer (défaut : toutes)
  --duration 600                              arrêt automatique après N secondes (défaut : Ctrl+C)

Requêtes :
  p4_console_raw        : flux brut typé -> console (append)
  p4_bronze_raw         : flux brut JSON (tel que lu dans Kafka) -> lake/bronze/transactions_raw/ (checkpoint dédié)
  p4_counts_city_status : nb de transactions par ville et statut -> console (complete)
  p4_watermark_5min     : fenêtres de 5 min avec watermark de 10 min -> console (update)
  p4_late_detector      : journalise les événements arrivant > 10 min après leur event_time
"""
import argparse
import json
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import BRONZE, CHECKPOINTS, KAFKA_BOOTSTRAP, TOPIC, TX_SCHEMA, get_spark, save_text

ap = argparse.ArgumentParser()
ap.add_argument("--queries", default="console,bronze,counts,watermark")
ap.add_argument("--duration", type=int, default=0)
ap.add_argument("--starting-offsets", default="latest")
ap.add_argument("--trigger", default="10 seconds")
args = ap.parse_args()
wanted = set(args.queries.split(","))

spark = get_spark("SahlPay-P4-Streaming")

# ----------------------------------------------------------------------------- source Kafka
# Table infinie : chaque message Kafka devient une nouvelle ligne (key, value, topic, partition, offset, timestamp)
kafka_df = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", args.starting_offsets)
            .option("groupIdPrefix", "sahlpay-p4")
            .load())

# value (binaire) -> colonnes typées avec from_json + schéma explicite de la Partie 3
parsed = (kafka_df
          .select(F.col("partition"), F.col("offset"), F.col("timestamp").alias("kafka_ts"),
                  F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("e"))
          .select("partition", "offset", "kafka_ts", "e.*"))

queries = []
late_log = []

# ----------------------------------------------------------------------------- 3. console (append)
if "console" in wanted:
    queries.append(
        parsed.select("tx_id", "type", "city", "channel", "status", "amount_mad", "event_time", "partition", "offset")
        .writeStream.queryName("p4_console_raw")
        .format("console").outputMode("append")
        .option("truncate", False).option("numRows", 10)
        .trigger(processingTime=args.trigger)
        .start())

# ----------------------------------------------------------------------------- 4. Bronze JSON brut
if "bronze" in wanted:
    queries.append(
        kafka_df.select(F.col("key").cast("string").alias("key"),
                        F.col("value").cast("string").alias("value"),      # JSON brut, inchangé
                        "topic", "partition", "offset",
                        F.col("timestamp").alias("kafka_ts"),
                        F.to_date("timestamp").alias("ingest_date"))
        .writeStream.queryName("p4_bronze_raw")
        .format("json").outputMode("append")
        .option("path", f"{BRONZE}/transactions_raw")
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_transactions_raw")
        .partitionBy("ingest_date")
        .trigger(processingTime="30 seconds")
        .start())

# ----------------------------------------------------------------------------- 5. comptage (complete)
if "counts" in wanted:
    queries.append(
        parsed.groupBy("city", "status").count().orderBy("city", "status")
        .writeStream.queryName("p4_counts_city_status")
        .format("console").outputMode("complete")
        .option("truncate", False).option("numRows", 100)
        .trigger(processingTime="30 seconds")
        .start())

# ----------------------------------------------------------------------------- 6. watermark 10 min
if "watermark" in wanted:
    windowed = (parsed
                .withWatermark("event_time", "10 minutes")
                .groupBy(F.window("event_time", "5 minutes"), "city")
                .agg(F.count("*").alias("nb_events")))
    queries.append(
        windowed.select(F.col("window.start").alias("win_start"), F.col("window.end").alias("win_end"),
                        "city", "nb_events")
        .writeStream.queryName("p4_watermark_5min")
        .format("console").outputMode("update")
        .option("truncate", False).option("numRows", 30)
        .trigger(processingTime=args.trigger)
        .start())

    # Détecteur : montre dans les logs les événements arrivés > 10 min après leur event_time.
    # Ce sont eux que l'opérateur avec watermark écarte (numRowsDroppedByWatermark augmente).
    def log_late(batch_df, batch_id):
        late = (batch_df
                .withColumn("lag_s", F.col("kafka_ts").cast("long") - F.col("event_time").cast("long"))
                .filter("lag_s > 600")
                .select("tx_id", "status", "city", "event_time", "kafka_ts", "lag_s")
                .collect())
        for r in late:
            line = (f"[batch {batch_id}] EVENEMENT TARDIF {r.tx_id} {r.status} {r.city} "
                    f"event_time={r.event_time} recu={r.kafka_ts} retard={r.lag_s}s "
                    f"-> retard > 10 min : event_time sous le watermark (max_event_time - 10 min), "
                    f"ignoré par l'agrégation fenêtrée (voir dropped_by_watermark)")
            print(line, flush=True)
            late_log.append(line)

    queries.append(
        parsed.writeStream.queryName("p4_late_detector")
        .foreachBatch(log_late)
        .trigger(processingTime=args.trigger)
        .start())


# ----------------------------------------------------------------------------- suivi
def report():
    for q in spark.streams.active:
        p = q.lastProgress
        if not p:
            continue
        line = f"[progress] {q.name:24s} batch={p['batchId']:<4} rows={p['numInputRows']:<6} " \
               f"in/s={p.get('inputRowsPerSecond', 0):7.1f} proc/s={p.get('processedRowsPerSecond', 0):7.1f}"
        if "watermark" in p.get("eventTime", {}):
            line += f" watermark={p['eventTime']['watermark']}"
        for so in p.get("stateOperators", []):
            line += f" state_rows={so['numRowsTotal']} dropped_by_watermark={so.get('numRowsDroppedByWatermark', 0)}"
        print(line, flush=True)
        if q.name == "p4_watermark_5min":
            late_log.append(line)


start = time.time()
try:
    while any(q.isActive for q in queries):
        time.sleep(15)
        report()
        if args.duration and time.time() - start > args.duration:
            break
except KeyboardInterrupt:
    pass
finally:
    for q in queries:
        q.stop()
    if late_log:
        save_text(f"part4_watermark_log_{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.txt", "\n".join(late_log))
    spark.stop()
