# %% [markdown]
# # Partie 1 — Mise en place du cluster et positionnement
# Lancement : JupyterLab (clic droit > Open With > Notebook) ou
# `docker compose exec jupyter spark-submit /home/work/jobs/part1_cluster.py`

# %%
from common import KAFKA_BOOTSTRAP, LAKE, TOPIC, get_spark, path_exists, save_json

# 4 coeurs : on demande tout le cluster pour afficher sa capacité complète
spark = get_spark("SahlPay-P1-Cluster", cores_max="4")
sc = spark.sparkContext

# %%
# defaultParallelism = somme des coeurs des executors enregistrés : on attend qu'ils le soient tous
import time
for _ in range(30):
    if sc._jsc.sc().getExecutorMemoryStatus().size() >= 1 + 4:   # driver + 4 executors (1 coeur chacun)
        break
    time.sleep(1)
executors = sc._jsc.sc().getExecutorMemoryStatus().keySet().toString()
info = {
    "spark_version": spark.version,
    "master": sc.master,
    "app_name": sc.appName,
    "application_id": sc.applicationId,
    "default_parallelism": sc.defaultParallelism,
    "driver_host": sc.getConf().get("spark.driver.host"),
    "block_managers (driver + executors)": executors,
    "spark_ui": sc.uiWebUrl,
}
for k, v in info.items():
    print(f"{k:38s}: {v}")

# %% [markdown]
# Petit job distribué pour vérifier que les deux Workers exécutent bien des tâches.

# %%
import socket

hosts = (sc.parallelize(range(1000), 8)
           .map(lambda _: socket.gethostname())
           .distinct()
           .collect())
print("Tâches exécutées sur les executors :", hosts)
info["executor_hosts"] = hosts

# %% [markdown]
# Vérification de MinIO (bucket `lake`) et du topic Kafka `transactions` (3 partitions).

# %%
info["bucket_lake_exists"] = path_exists(spark, LAKE + "/")
print("Bucket lake accessible via S3A :", info["bucket_lake_exists"])

from kafka import KafkaConsumer

consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
partitions = consumer.partitions_for_topic(TOPIC)
consumer.close()
info["kafka_topic_partitions"] = sorted(partitions or [])
print(f"Topic {TOPIC} : partitions {info['kafka_topic_partitions']}")

save_json("part1_cluster_info.json", info)

# %%
spark.stop()
