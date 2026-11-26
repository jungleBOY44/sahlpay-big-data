# %% [markdown]
# # Partie 3 — Spark SQL et DataFrames

# %%
import json
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import (HISTORY_PATH, MERCHANT_SCHEMA, MERCHANTS_PATH, RESULTS_DIR, SILVER, TX_SCHEMA,
                    amount_band_col, get_spark, save_json, save_text, timed)

spark = get_spark("SahlPay-P3-SQL")
timings = {}

# %% [markdown]
# ## 1. Lecture avec schéma explicite (StructType, pas d'inférence)

# %%
tx = spark.read.schema(TX_SCHEMA).json(HISTORY_PATH)
merchants = spark.read.schema(MERCHANT_SCHEMA).json(MERCHANTS_PATH)
tx.printSchema()
merchants.show(5, truncate=False)

# Dédoublonnage : même tx_id + même status = même événement ré-émis
tx_clean = tx.dropDuplicates(["tx_id", "status"]).cache()
print("événements bruts :", tx.count(), "| après dédoublonnage :", tx_clean.count())

completed = tx_clean.filter(F.col("status") == "COMPLETED")

# %% [markdown]
# ## 2. Montant par ville — API DataFrame puis SQL

# %%
by_city_df = (completed.groupBy("city")
              .agg(F.round(F.sum("amount_mad"), 2).alias("total_mad"),
                   F.count("*").alias("nb_tx"),
                   F.round(F.avg("amount_mad"), 2).alias("avg_mad"))
              .orderBy(F.desc("total_mad")))
by_city_df.show()

tx_clean.createOrReplaceTempView("transactions")
by_city_sql = spark.sql("""
    SELECT city,
           ROUND(SUM(amount_mad), 2) AS total_mad,
           COUNT(*)                  AS nb_tx,
           ROUND(AVG(amount_mad), 2) AS avg_mad
    FROM transactions
    WHERE status = 'COMPLETED'
    GROUP BY city
    ORDER BY total_mad DESC
""")
by_city_sql.show()
# Les deux plans physiques sont identiques : DataFrame et SQL passent par le même optimiseur Catalyst.
assert sorted(by_city_df.collect()) == sorted(by_city_sql.collect())

# %% [markdown]
# ## 3. Jointure P2M x merchants : montant encaissé par catégorie et par ville

# %%
p2m = completed.filter(F.col("type") == "P2M")
joined = p2m.join(merchants, p2m.payee_id == merchants.merchant_id, "inner")
by_cat_city = (joined.groupBy("category", merchants.city.alias("merchant_city"))
               .agg(F.round(F.sum("amount_mad"), 2).alias("total_mad"), F.count("*").alias("nb_tx"))
               .orderBy(F.desc("total_mad")))
by_cat_city.show(20, truncate=False)

# %% [markdown]
# ## 4. UDF Python `amount_band` vs expression native `when/otherwise`

# %%
@F.udf(returnType=StringType())
def amount_band(amount_mad):
    if amount_mad is None:
        return None
    if amount_mad < 50:
        return "micro"
    if amount_mad <= 2000:
        return "standard"
    return "eleve"

def bench(label, df):
    df.groupBy("amount_band").count().collect()            # échauffement
    runs = []
    for i in range(3):
        with timed(f"{label}_run{i}", timings):
            df.groupBy("amount_band").count().collect()
        runs.append(timings[f"{label}_run{i}"])
    timings[f"{label}_median"] = sorted(runs)[1]

with_udf = tx_clean.withColumn("amount_band", amount_band("amount_mad"))
with_native = tx_clean.withColumn("amount_band", amount_band_col("amount_mad"))
bench("band_python_udf", with_udf)
bench("band_when_otherwise", with_native)
with_native.groupBy("amount_band").count().show()

# Le plan de la version UDF contient un BatchEvalPython (sérialisation JVM <-> worker Python)
with_udf.groupBy("amount_band").count().explain()
with_native.groupBy("amount_band").count().explain()

# %% [markdown]
# ## 5. Écriture Silver en Parquet partitionné par `city`

# %%
silver_history = (tx_clean
                  .withColumn("amount_band", amount_band_col("amount_mad"))
                  .withColumn("event_date", F.to_date("event_time")))
with timed("write_silver_parquet", timings):
    (silver_history.write.mode("overwrite")
        .partitionBy("city")
        .parquet(f"{SILVER}/transactions_history"))
print(spark.read.parquet(f"{SILVER}/transactions_history").groupBy("city").count().orderBy("city").collect())

# %% [markdown]
# ## 6. explain(True) sur la jointure : plans logique / optimisé / physique
# `merchants` (300 lignes, ~44 Ko) est sous le seuil `spark.sql.autoBroadcastJoinThreshold` (10 Mo)
# => **BroadcastHashJoin**. En désactivant le broadcast, Spark choisit un **SortMergeJoin** (2 shuffles).

# %%
def plan_text(df):
    """Texte complet de explain(True) : Parsed / Analyzed / Optimized Logical Plan + Physical Plan."""
    return df._jdf.queryExecution().toString()

join_query = by_cat_city
join_query.explain(True)
explain_bhj = plan_text(join_query)

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
join_smj = (p2m.join(merchants, p2m.payee_id == merchants.merchant_id, "inner")
               .groupBy("category", merchants.city.alias("merchant_city"))
               .agg(F.round(F.sum("amount_mad"), 2).alias("total_mad"), F.count("*").alias("nb_tx")))
join_smj.explain(True)
explain_smj = plan_text(join_smj)
with timed("join_sortmerge", timings):
    join_smj.collect()
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
with timed("join_broadcast", timings):
    join_query.collect()

save_text("part3_explain_broadcast.txt", explain_bhj)
save_text("part3_explain_sortmerge.txt", explain_smj)
print("BroadcastHashJoin présent :", "BroadcastHashJoin" in explain_bhj)
print("SortMergeJoin présent (broadcast désactivé) :", "SortMergeJoin" in explain_smj)

# %% [markdown]
# ## 7. Temps mesurés : même calcul « total par ville » que la Partie 2 (RDD) mais en DataFrame

# %%
def e2e_df():
    return (spark.read.schema(TX_SCHEMA).json(HISTORY_PATH)
                 .filter(F.col("status") == "COMPLETED")
                 .dropDuplicates(["tx_id", "status"])
                 .groupBy("city").agg(F.sum("amount_mad"))
                 .collect())

e2e_df()
runs = []
for i in range(3):
    with timed(f"e2e_total_by_city_run{i}", timings):
        e2e_df()
    runs.append(timings[f"e2e_total_by_city_run{i}"])
timings["e2e_total_by_city_median"] = sorted(runs)[1]

p2_path = os.path.join(RESULTS_DIR, "part2_results.json")
if os.path.exists(p2_path):
    with open(p2_path, encoding="utf-8") as f:
        rdd_t = json.load(f)["timings_s"].get("e2e_total_by_city_median")
    df_t = timings["e2e_total_by_city_median"]
    print(f"RDD (Partie 2) : {rdd_t:.2f} s | DataFrame (Partie 3) : {df_t:.2f} s | gain x{rdd_t / df_t:.1f}")

save_json("part3_results.json", {
    "by_city": [r.asDict() for r in by_city_df.collect()],
    "by_category_city_top20": [r.asDict() for r in by_cat_city.limit(20).collect()],
    "timings_s": timings,
})

# %%
spark.stop()
