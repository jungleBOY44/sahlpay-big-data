# %% [markdown]
# # Partie 6a — Graphe comptes–appareils–bénéficiaires avec GraphFrames (PySpark)
# Versions : Spark 3.5.3 / Scala 2.12 / GraphFrames 0.8.3-spark3.5-s_2.12 (jar pré-installé dans l'image,
# équivalent de `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 --repositories https://repos.spark-packages.org`).
#
# Étapes : préparation des sommets/arêtes depuis Silver -> GraphFrame -> contrôles -> motifs find() -> degrés
# -> export Parquet des tables du graphe pour GraphX (Scala).

# %%
from pyspark.sql import functions as F

from common import GOLD, SILVER, get_spark, path_exists, read_merchants, save_json, timed

spark = get_spark("SahlPay-P6-GraphFrames")
from graphframes import GraphFrame     # module Python fourni par le jar GraphFrames

timings = {}
GRAPH_MODEL = f"{GOLD}/graph_model"

# %% [markdown]
# ## 1. Préparation des données depuis la couche Silver
# On combine l'historique batch (Partie 3) et le flux nettoyé (Partie 5) s'il existe.

# %%
TX_COLS = ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city", "channel", "status",
           "amount_mad", "event_time"]
sources = [p for p in (f"{SILVER}/transactions_history", f"{SILVER}/transactions_clean") if path_exists(spark, p)]
print("Sources Silver :", sources)
tx = None
for p in sources:
    df = spark.read.parquet(p).select(*TX_COLS)
    tx = df if tx is None else tx.unionByName(df)
tx = tx.dropDuplicates(["tx_id", "status"]).cache()
print("événements Silver :", tx.count())

completed = tx.filter(F.col("status") == "COMPLETED")
initiated = tx.filter(F.col("status") == "INITIATED")   # 1 par transaction : relie compte et appareil

# %% [markdown]
# ### Arêtes agrégées (nombre et montant total des transactions)
# * `USES_DEVICE` : compte -> appareil (toute tentative, même rejetée, prouve l'usage de l'appareil)
# * `PAYS` : compte -> commerçant (paiements P2M validés)
# * `TRANSFERS_TO` : compte -> compte (virements P2P validés)

# %%
def agg_edges(df, src, dst, rel):
    return (df.groupBy(F.col(src).alias("src"), F.col(dst).alias("dst"))
              .agg(F.count("*").alias("tx_count"), F.round(F.sum("amount_mad"), 2).alias("total_amount"))
              .withColumn("relationship", F.lit(rel)))

uses_device = agg_edges(initiated, "payer_wallet", "device_id", "USES_DEVICE")
pays = agg_edges(completed.filter(F.col("type") == "P2M"), "payer_wallet", "payee_id", "PAYS")
transfers = agg_edges(completed.filter(F.col("type") == "P2P"), "payer_wallet", "payee_id", "TRANSFERS_TO")
edges_all = uses_device.unionByName(pays).unionByName(transfers)

# %% [markdown]
# ### Sommets typés avec identifiants stables (`W-…`, `D-…`, `M-…`)

# %%
merchants = read_merchants(spark)
wallets_v = (tx.select(F.col("payer_wallet").alias("id"))
             .union(tx.filter(F.col("type") == "P2P").select(F.col("payee_id").alias("id")))
             .distinct()
             .withColumn("type", F.lit("wallet")))
devices_v = tx.select(F.col("device_id").alias("id")).distinct().withColumn("type", F.lit("device"))
merchants_v = merchants.select(F.col("merchant_id").alias("id"), F.lit("merchant").alias("type"),
                               F.col("name"), F.col("city"), F.col("category"))
vertices = (wallets_v.withColumn("name", F.lit(None).cast("string"))
            .withColumn("city", F.lit(None).cast("string")).withColumn("category", F.lit(None).cast("string"))
            .unionByName(devices_v.withColumn("name", F.lit(None).cast("string"))
                         .withColumn("city", F.lit(None).cast("string")).withColumn("category", F.lit(None).cast("string")))
            .unionByName(merchants_v)
            .dropDuplicates(["id"])
            .cache())

# Exclusion des arêtes orphelines (extrémité absente des sommets), ex. commerçant inconnu du référentiel
ids = vertices.select("id")
edges = (edges_all.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
                  .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi")
                  .select("src", "dst", "relationship", "tx_count", "total_amount")
                  .cache())
n_orphans_removed = edges_all.count() - edges.count()
print("arêtes orphelines exclues :", n_orphans_removed)

# %% [markdown]
# ## 2. GraphFrame + contrôles

# %%
with timed("graphframe_build", timings):
    g = GraphFrame(vertices, edges)
    g.vertices.count(), g.edges.count()

print("Sommets par type :")
g.vertices.groupBy("type").count().orderBy("type").show()
print("Arêtes par relation :")
g.edges.groupBy("relationship").agg(F.count("*").alias("nb_aretes"), F.sum("tx_count").alias("nb_tx"),
                                    F.round(F.sum("total_amount"), 2).alias("montant")).show()
orphans = (g.edges.join(g.vertices.withColumnRenamed("id", "src"), "src", "left_anti").count()
           + g.edges.join(g.vertices.withColumnRenamed("id", "dst"), "dst", "left_anti").count())
print("arêtes orphelines restantes :", orphans)
assert orphans == 0

# %% [markdown]
# ## 3. Motifs avec find()
# ### 3a. Appareils partagés par plusieurs comptes : `(a)-[e1]->(d); (b)-[e2]->(d)`

# %%
# Sous-graphe USES_DEVICE : évite de générer les paires de payeurs d'un même commerçant (arêtes PAYS)
g_devices = GraphFrame(vertices.filter("type IN ('wallet', 'device')"), edges.filter("relationship = 'USES_DEVICE'"))
with timed("motif_shared_device", timings):
    shared_pairs = (g_devices.find("(a)-[e1]->(d); (b)-[e2]->(d)")
                    .filter("e1.relationship = 'USES_DEVICE' AND e2.relationship = 'USES_DEVICE'")
                    .filter("a.id < b.id"))
    shared_devices = (shared_pairs
                      .select(F.col("d.id").alias("device_id"), F.col("a.id").alias("w1"), F.col("b.id").alias("w2"))
                      .select("device_id", F.explode(F.array("w1", "w2")).alias("wallet"))
                      .groupBy("device_id")
                      .agg(F.countDistinct("wallet").alias("nb_wallets"),
                           F.sort_array(F.collect_set("wallet")).alias("wallets"))
                      .orderBy(F.desc("nb_wallets"))
                      .cache())
    n_shared = shared_devices.count()
print("appareils utilisés par >= 2 comptes :", n_shared)
shared_devices.show(10, truncate=100)

# %% [markdown]
# ### 3b. Transferts circulaires : `(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)`
# Recherche sur le sous-graphe des virements (limite l'explosion combinatoire des jointures).
# `a.id < b.id AND a.id < c.id` ne garde qu'une rotation par cycle.

# %%
g_transfers = GraphFrame(vertices.filter("type = 'wallet'"), edges.filter("relationship = 'TRANSFERS_TO'"))
with timed("motif_cycles", timings):
    cycles = (g_transfers.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
              .filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
              .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
                      (F.col("e1.tx_count") + F.col("e2.tx_count") + F.col("e3.tx_count")).alias("nb_tx"),
                      F.round(F.col("e1.total_amount") + F.col("e2.total_amount") + F.col("e3.total_amount"), 2)
                      .alias("montant_cycle"))
              .cache())
    n_cycles = cycles.count()
print("cycles A->B->C->A :", n_cycles)
cycles.orderBy(F.desc("montant_cycle")).show(truncate=False)

# %% [markdown]
# ### 3c. Chaînes compte -> compte -> commerçant : `(a)-[e1]->(b); (b)-[e2]->(m)`

# %%
with timed("motif_chains", timings):
    chains = (g.find("(a)-[e1]->(b); (b)-[e2]->(m)")
              .filter("e1.relationship = 'TRANSFERS_TO' AND e2.relationship = 'PAYS'")
              .select(F.col("a.id").alias("source"), F.col("b.id").alias("intermediaire"),
                      F.col("m.id").alias("commercant"), F.col("m.category").alias("categorie"),
                      F.col("e1.total_amount").alias("montant_virement"),
                      F.col("e2.total_amount").alias("montant_paiement")))
    n_chains = chains.count()
print("chaînes compte -> compte -> commerçant :", n_chains)
chains.orderBy(F.desc("montant_virement")).show(10, truncate=False)

# %% [markdown]
# ## Degrés et comptes collecteurs (nombreux virements reçus)

# %%
with timed("degrees_transfers", timings):
    in_deg = g_transfers.inDegrees            # nb de comptes distincts qui envoient vers ce compte
    out_deg = g_transfers.outDegrees
    received = (edges.filter("relationship = 'TRANSFERS_TO'").groupBy(F.col("dst").alias("id"))
                .agg(F.sum("tx_count").alias("nb_virements_recus"),
                     F.round(F.sum("total_amount") / F.sum("tx_count"), 2).alias("montant_moyen_recu")))
    gf_degrees = (g_transfers.vertices.select("id")
                  .join(in_deg, "id", "left").join(out_deg, "id", "left")
                  .join(received, "id", "left")
                  .fillna(0, ["inDegree", "outDegree", "nb_virements_recus"])
                  .withColumn("degree", F.col("inDegree") + F.col("outDegree"))
                  .cache())
    gf_degrees.count()
print("Top comptes par nombre d'émetteurs distincts (inDegree) :")
gf_degrees.orderBy(F.desc("inDegree")).show(10)

# %% [markdown]
# ## Export Parquet des tables du graphe (entrée de GraphX en Scala) + degrés GraphFrames

# %%
with timed("export_parquet", timings):
    vertices.write.mode("overwrite").parquet(f"{GRAPH_MODEL}/vertices")
    edges.write.mode("overwrite").parquet(f"{GRAPH_MODEL}/edges")
    gf_degrees.write.mode("overwrite").parquet(f"{GRAPH_MODEL}/graphframes_degrees_transfers")
    shared_devices.write.mode("overwrite").parquet(f"{GRAPH_MODEL}/motif_shared_devices")
    cycles.write.mode("overwrite").parquet(f"{GRAPH_MODEL}/motif_cycles")
    chains.write.mode("overwrite").parquet(f"{GRAPH_MODEL}/motif_chains")

save_json("part6_graphframes.json", {
    "vertices_by_type": {r["type"]: r["count"] for r in g.vertices.groupBy("type").count().collect()},
    "edges_by_relationship": {r["relationship"]: r["count"] for r in g.edges.groupBy("relationship").count().collect()},
    "orphan_edges_removed": n_orphans_removed,
    "shared_devices_ge2": n_shared, "cycles": n_cycles, "chains": n_chains,
    "timings_s": timings,
})

# %%
spark.stop()
