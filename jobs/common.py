"""Utilitaires partagés par les jobs SahlPay (session Spark, schémas, chemins du lake)."""
import json
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

LAKE = os.environ.get("LAKE", "s3a://lake")
BRONZE = f"{LAKE}/bronze"
SILVER = f"{LAKE}/silver"
GOLD = f"{LAKE}/gold"
CHECKPOINTS = f"{LAKE}/checkpoints"
MERCHANTS_PATH = f"{LAKE}/reference/merchants.json"
HISTORY_PATH = f"{BRONZE}/history/transactions_history.jsonl"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "transactions"

RESULTS_DIR = os.environ.get("RESULTS_DIR", "/home/work/results")

# Schéma explicite des événements (pas d'inférence)
TX_SCHEMA = StructType([
    StructField("tx_id", StringType(), False),
    StructField("type", StringType(), True),          # P2M | P2P
    StructField("payer_wallet", StringType(), True),
    StructField("payee_id", StringType(), True),      # M-... (P2M) ou W-... (P2P)
    StructField("device_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("channel", StringType(), True),       # APP | QR | USSD
    StructField("status", StringType(), True),        # INITIATED | AUTHORIZED | COMPLETED | REJECTED | REVERSED
    StructField("amount_mad", DoubleType(), True),
    StructField("event_time", TimestampType(), True),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def get_spark(app_name: str, cores_max: str = None, conf: dict = None) -> SparkSession:
    """SparkSession connectée au master standalone (config S3A/Delta dans spark-defaults.conf)."""
    builder = (SparkSession.builder
               .appName(app_name)
               .master(os.environ.get("SPARK_MASTER", "spark://spark-master:7077"))
               .config("spark.cores.max", cores_max or os.environ.get("SPARK_CORES_MAX", "2")))
    for k, v in (conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # rend ce module importable côté executors (fonctions sérialisées qui y feraient référence)
    spark.sparkContext.addPyFile(os.path.abspath(__file__))
    return spark


def amount_band_col(col="amount_mad"):
    """Tranche de montant en expression native (when/otherwise) : optimisable par Catalyst."""
    c = F.col(col)
    return (F.when(c < 50, "micro")
             .when(c <= 2000, "standard")
             .otherwise("eleve"))


def read_merchants(spark):
    return spark.read.schema(MERCHANT_SCHEMA).json(MERCHANTS_PATH)


def path_exists(spark, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(p)


@contextmanager
def timed(label: str, store: dict = None):
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    print(f"[timing] {label}: {dt:.2f} s")
    if store is not None:
        store[label] = round(dt, 3)


def save_json(name: str, obj):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, name)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False, default=str)
    print(f"-> {path}")


def save_text(name: str, text: str):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, name)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"-> {path}")
