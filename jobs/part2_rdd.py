# %% [markdown]
# # Partie 2 — Traitement batch avec SparkCore (RDD)
# Pré-requis : `transactions_history.jsonl` copié dans `lake/bronze/history/`
# (voir README : `python producer/producer.py --mode file --n 50000` puis `scripts/upload_history.sh`).

# %%
import json
from operator import add

from common import HISTORY_PATH, get_spark, save_json, save_text, timed

spark = get_spark("SahlPay-P2-RDD")
sc = spark.sparkContext
timings = {}

# %% [markdown]
# ## 1. Chargement en RDD + parsing JSON
# `textFile` et `map` sont des **transformations** (lazy) : rien n'est lu tant qu'aucune action n'est appelée.

# %%
def parse(line):
    try:
        return [json.loads(line)]
    except ValueError:          # ligne corrompue => ignorée plutôt que de faire échouer le job
        return []

raw = sc.textFile(HISTORY_PATH)                      # transformation
events = raw.flatMap(parse)                          # transformation

with timed("count_events", timings):
    print("Événements lus :", events.count())        # ACTION => déclenche la lecture

# %% [markdown]
# ## 2. Filtre COMPLETED (+ dédoublonnage des ~2 % d'événements ré-émis)
# Les doublons ont le même `tx_id` et le même `status` : on garde un seul COMPLETED par `tx_id`.

# %%
completed = (events
             .filter(lambda e: e["status"] == "COMPLETED")            # transformation (narrow)
             .map(lambda e: (e["tx_id"], e))                          # transformation (narrow)
             .reduceByKey(lambda a, b: a)                             # transformation (wide : shuffle)
             .values()
             .cache())

with timed("count_completed", timings):
    n_completed = completed.count()                                  # ACTION
print("Transactions COMPLETED (dédoublonnées) :", n_completed)

# %% [markdown]
# ## 3. Montant total encaissé par ville (map + reduceByKey)

# %%
total_by_city = completed.map(lambda e: (e["city"], e["amount_mad"])).reduceByKey(add)

# %% [markdown]
# ## 4. Montant moyen par ville — somme et nombre en un seul passage
# Version `reduceByKey` sur des couples (somme, nombre), puis version `aggregateByKey`.

# %%
sum_count = (completed
             .map(lambda e: (e["city"], (e["amount_mad"], 1)))
             .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))

sum_count_agg = completed.map(lambda e: (e["city"], e["amount_mad"])).aggregateByKey(
    (0.0, 0),                                          # valeur neutre (somme, nombre)
    lambda acc, x: (acc[0] + x, acc[1] + 1),           # fusion dans une partition
    lambda a, b: (a[0] + b[0], a[1] + b[1]),           # fusion entre partitions
)

city_stats = sum_count.mapValues(lambda s: (round(s[0], 2), s[1], round(s[0] / s[1], 2)))

with timed("city_total_avg", timings):
    rows = sorted(city_stats.collect(), key=lambda kv: -kv[1][0])   # ACTION
    check = dict(sum_count_agg.collect())                           # ACTION

print(f"{'Ville':12s} {'Total (MAD)':>14s} {'Nb tx':>7s} {'Moyenne':>9s}")
for city, (total, n, avg) in rows:
    assert abs(check[city][0] - total) < 1 and check[city][1] == n   # reduceByKey == aggregateByKey
    print(f"{city:12s} {total:14,.2f} {n:7d} {avg:9.2f}")

# %% [markdown]
# ## 5. Top 5 des commerçants par nombre de paiements validés (takeOrdered)

# %%
with timed("top5_merchants", timings):
    top5 = (completed
            .filter(lambda e: e["type"] == "P2M")
            .map(lambda e: (e["payee_id"], 1))
            .reduceByKey(add)
            .takeOrdered(5, key=lambda kv: -kv[1]))                 # ACTION
for rank, (merchant, n) in enumerate(top5, 1):
    print(f"{rank}. {merchant} : {n} paiements")

# %% [markdown]
# ## 6. Lineage (toDebugString)
# Chaque niveau d'indentation `+-` correspond à une frontière de **stage** (shuffle).

# %%
lineage = city_stats.toDebugString().decode("utf-8")
print(lineage)
save_text("part2_lineage.txt", lineage)

# %% [markdown]
# **Transformations (lazy)** : `textFile`, `flatMap`, `filter`, `map`, `reduceByKey`, `aggregateByKey`,
# `values`, `mapValues`, `cache`.
# **Actions** : `count`, `collect`, `takeOrdered` — ce sont elles qui soumettent un job au DAGScheduler.
#
# Pour le rapport : ouvrir Spark UI (http://localhost:4040 pendant l'exécution, ou le History Server
# http://localhost:18080 ensuite) > Jobs > job « collect » > DAG Visualization.

# %% [markdown]
# ## Mesure de référence pour la comparaison RDD / DataFrame (Partie 3)
# Même calcul de bout en bout (lecture -> parsing -> filtre -> dédoublonnage -> total par ville), sans cache.

# %%
def e2e_rdd():
    return (sc.textFile(HISTORY_PATH).flatMap(parse)
              .filter(lambda e: e["status"] == "COMPLETED")
              .map(lambda e: (e["tx_id"], e)).reduceByKey(lambda a, b: a).values()
              .map(lambda e: (e["city"], e["amount_mad"])).reduceByKey(add)
              .collect())

e2e_rdd()                                   # échauffement (JIT, connexions S3A)
runs = []
for i in range(3):
    with timed(f"e2e_total_by_city_run{i}", timings):
        e2e_rdd()
    runs.append(timings[f"e2e_total_by_city_run{i}"])
timings["e2e_total_by_city_median"] = sorted(runs)[1]

# %%
save_json("part2_results.json", {
    "city_stats": [{"city": c, "total_mad": t, "nb_tx": n, "avg_mad": a} for c, (t, n, a) in rows],
    "top5_merchants": top5,
    "timings_s": timings,
})

# %%
spark.stop()
