# %% [markdown]
# # Partie 6c — Comparaison GraphX / GraphFrames, anomalies, restitution
# Pré-requis : `part6_graphframes.py` puis `scripts/run_graphx.sh` (GraphX Scala).
#
# Rappel : une structure inhabituelle (appareil partagé, cycle, compte collecteur, forte centralité)
# est un **signal à investiguer**, pas une preuve automatique de fraude.

# %%
import json
import os

from pyspark.sql import functions as F

from common import GOLD, RESULTS_DIR, get_spark, save_json

spark = get_spark("SahlPay-P6-Anomalies")
GM, GX = f"{GOLD}/graph_model", f"{GOLD}/graphx"

vertices = spark.read.parquet(f"{GM}/vertices")
edges = spark.read.parquet(f"{GM}/edges")
gf_deg = spark.read.parquet(f"{GM}/graphframes_degrees_transfers")
shared_devices = spark.read.parquet(f"{GM}/motif_shared_devices")
cycles = spark.read.parquet(f"{GM}/motif_cycles")
gx_deg = spark.read.parquet(f"{GX}/degrees_transfers")
cc_transfers = spark.read.parquet(f"{GX}/components_transfers")
cc_devices = spark.read.parquet(f"{GX}/components_devices")
pagerank = spark.read.parquet(f"{GX}/pagerank_transfers")

# %% [markdown]
# ## 1. Comparaison des degrés GraphX vs GraphFrames (même sous-graphe : virements entre comptes)

# %%
cmp = (gf_deg.select("id", F.col("inDegree").alias("gf_in"), F.col("outDegree").alias("gf_out"))
       .join(gx_deg.select("id", F.col("inDegree").alias("gx_in"), F.col("outDegree").alias("gx_out")), "id", "full"))
n_total = cmp.count()
n_equal = cmp.filter("gf_in = gx_in AND gf_out = gx_out").count()
print(f"comptes comparés : {n_total} | degrés identiques : {n_equal} | écarts : {n_total - n_equal}")
cmp.filter("gf_in != gx_in OR gf_out != gx_out OR gf_in IS NULL OR gx_in IS NULL").show(10)
print("Exemple (comptes les plus connectés) :")
cmp.orderBy(F.desc("gf_in")).show(8)

with open(os.path.join(RESULTS_DIR, "part6_graphframes.json"), encoding="utf-8") as f:
    gf_timings = json.load(f)["timings_s"]
gx_timings = {r["step"]: round(r["seconds"], 3) for r in spark.read.parquet(f"{GX}/timings").collect()}
print("Temps GraphFrames :", gf_timings)
print("Temps GraphX      :", gx_timings)

# %% [markdown]
# ## 2. Seuils explicites et liste motivée des cas inhabituels

# %%
SEUILS = {
    "comptes_par_appareil_min": 5,        # un téléphone familial partagé à 2-3 comptes reste normal
    "emetteurs_distincts_min": 20,        # nb de comptes distincts qui virent vers un même compte
    "montant_moyen_recu_max": 100.0,      # ... par petits montants (MAD)
    "taille_composante_appareils_min": 8, # comptes + appareils reliés par USES_DEVICE
    "cycle_longueur": 3,                  # présence d'un cycle A -> B -> C -> A
}
print(json.dumps(SEUILS, indent=2))

case_cols = ["anomaly_type", "entity_id", "metric", "metric_value", "threshold", "reason", "related_entities"]

c_shared = (shared_devices.filter(F.col("nb_wallets") >= SEUILS["comptes_par_appareil_min"])
            .select(F.lit("shared_device").alias("anomaly_type"), F.col("device_id").alias("entity_id"),
                    F.lit("nb_wallets").alias("metric"), F.col("nb_wallets").cast("double").alias("metric_value"),
                    F.lit(float(SEUILS["comptes_par_appareil_min"])).alias("threshold"),
                    F.concat(F.lit("Appareil utilisé par "), F.col("nb_wallets"), F.lit(" comptes distincts")).alias("reason"),
                    F.col("wallets").alias("related_entities")))

c_cycles = cycles.select(
    F.lit("circular_transfer").alias("anomaly_type"),
    F.concat_ws("->", "a", "b", "c", "a").alias("entity_id"),
    F.lit("montant_cycle").alias("metric"), F.col("montant_cycle").alias("metric_value"),
    F.lit(3.0).alias("threshold"),
    F.concat(F.lit("Cycle de virements de longueur 3 ("), F.col("nb_tx"), F.lit(" virements, "),
             F.col("montant_cycle"), F.lit(" MAD)")).alias("reason"),
    F.sort_array(F.array("a", "b", "c")).alias("related_entities"))

senders = edges.filter("relationship = 'TRANSFERS_TO'").groupBy(F.col("dst").alias("id")) \
    .agg(F.sort_array(F.collect_set("src")).alias("senders"))
c_collectors = (gf_deg.filter((F.col("inDegree") >= SEUILS["emetteurs_distincts_min"]) &
                              (F.col("montant_moyen_recu") <= SEUILS["montant_moyen_recu_max"]))
                .join(senders, "id")
                .select(F.lit("collector_account").alias("anomaly_type"), F.col("id").alias("entity_id"),
                        F.lit("emetteurs_distincts").alias("metric"), F.col("inDegree").cast("double").alias("metric_value"),
                        F.lit(float(SEUILS["emetteurs_distincts_min"])).alias("threshold"),
                        F.concat(F.lit("Reçoit "), F.col("nb_virements_recus"), F.lit(" virements de "),
                                 F.col("inDegree"), F.lit(" comptes, montant moyen "), F.col("montant_moyen_recu"),
                                 F.lit(" MAD")).alias("reason"),
                        F.col("senders").alias("related_entities")))

members = cc_devices.groupBy("component").agg(F.sort_array(F.collect_list("id")).alias("members"),
                                              F.first("component_size").alias("component_size"))
c_components = (members.filter(F.col("component_size") >= SEUILS["taille_composante_appareils_min"])
                .select(F.lit("large_device_component").alias("anomaly_type"), F.col("component").alias("entity_id"),
                        F.lit("component_size").alias("metric"), F.col("component_size").cast("double").alias("metric_value"),
                        F.lit(float(SEUILS["taille_composante_appareils_min"])).alias("threshold"),
                        F.concat(F.lit("Composante comptes-appareils de "), F.col("component_size"),
                                 F.lit(" sommets")).alias("reason"),
                        F.col("members").alias("related_entities")))

cases = (c_shared.unionByName(c_cycles).unionByName(c_collectors).unionByName(c_components)
         .withColumn("detected_at", F.current_timestamp())
         .cache())
print("Cas inhabituels par type :")
cases.groupBy("anomaly_type").count().show()
cases.select("anomaly_type", "entity_id", "reason").show(50, truncate=110)

# %% [markdown]
# ## 3. Vérification contre les scénarios injectés par producer.py et faux positifs

# %%
with open("/home/work/data/fraud_ground_truth.json", encoding="utf-8") as f:
    truth = json.load(f)
rows = {t: [r.asDict() for r in cases.filter(F.col("anomaly_type") == t).collect()]
        for t in ["shared_device", "circular_transfer", "collector_account", "large_device_component"]}

true_device = truth["shared_device"]["device_id"]
true_dev_wallets = set(truth["shared_device"]["wallets"])
rings = [frozenset(r) for r in truth["circular_transfers"]]
true_wallets = true_dev_wallets | set().union(*rings) | set(truth["collectors"])

def flagged(row):
    """Un cas est un vrai positif s'il porte sur une entité injectée."""
    t = row["anomaly_type"]
    if t == "shared_device":
        return row["entity_id"] == true_device
    if t == "circular_transfer":
        return frozenset(row["related_entities"]) in rings
    if t == "collector_account":
        return row["entity_id"] in truth["collectors"]
    return true_device in row["related_entities"]

evaluation = {}
for t, rs in rows.items():
    tp = sum(flagged(r) for r in rs)
    evaluation[t] = {"signales": len(rs), "vrais_positifs": tp, "faux_positifs": len(rs) - tp}
dev_rows = [r for r in rows["shared_device"] if r["entity_id"] == true_device]
evaluation["shared_device"]["comptes_retrouves"] = (
    f"{len(true_dev_wallets & set(dev_rows[0]['related_entities']))}/{len(true_dev_wallets)}" if dev_rows else "0")
evaluation["circular_transfer"]["anneaux_retrouves"] = (
    f"{len({frozenset(r['related_entities']) for r in rows['circular_transfer']} & set(rings))}/{len(rings)}")
evaluation["collector_account"]["collecteurs_retrouves"] = (
    f"{len({r['entity_id'] for r in rows['collector_account']} & set(truth['collectors']))}/{len(truth['collectors'])}")
print(json.dumps(evaluation, indent=2, ensure_ascii=False))

is_injected = F.udf(lambda t, e, rel: bool(flagged({"anomaly_type": t, "entity_id": e, "related_entities": rel})), "boolean")
cases = cases.withColumn("scenario_injecte", is_injected("anomaly_type", "entity_id", "related_entities"))

# %% [markdown]
# ## 4. Restitution : Parquet partitionné par type d'anomalie + métriques pour le tableau de bord

# %%
cases.write.mode("overwrite").partitionBy("anomaly_type").parquet(f"{GOLD}/graph_analysis")

wallet_amounts = edges.filter("relationship IN ('TRANSFERS_TO', 'PAYS')").groupBy(F.col("src").alias("id")) \
    .agg(F.sum("total_amount").alias("montant_emis"))
impl = (cases.select("anomaly_type", F.explode(F.array_union(F.array("entity_id"), "related_entities")).alias("id"))
        .filter(F.col("id").rlike("^W-[0-9]+$")).distinct())   # comptes uniquement (pas les libellés de cycle)
metrics = (cases.groupBy("anomaly_type").agg(F.count("*").alias("nb_cas"),
                                              F.sum(F.col("scenario_injecte").cast("int")).alias("nb_scenarios_injectes"))
           .join(impl.groupBy("anomaly_type").agg(F.countDistinct("id").alias("nb_comptes_impliques")), "anomaly_type", "left")
           .join(impl.join(wallet_amounts, "id").groupBy("anomaly_type")
                 .agg(F.round(F.sum("montant_emis"), 2).alias("montant_emis_par_ces_comptes")), "anomaly_type", "left"))
metrics.show(truncate=False)
metrics.write.mode("overwrite").parquet(f"{GOLD}/graph_metrics")

top_pr = pagerank.orderBy(F.desc("pagerank")).limit(10)
top_pr.show(truncate=False)

graph_summary = {
    "seuils": SEUILS,
    "evaluation": evaluation,
    "degres_identiques_graphx_graphframes": f"{n_equal}/{n_total}",
    "temps_graphframes_s": gf_timings,
    "temps_graphx_s": gx_timings,
    "composantes_transferts_non_singletons": cc_transfers.filter("component_size > 1").select("component").distinct().count(),
    "plus_grande_composante_transferts": cc_transfers.agg(F.max("component_size")).first()[0],
    "top10_pagerank": [r.asDict() for r in top_pr.collect()],
    "metriques_tableau_de_bord": [r.asDict() for r in metrics.collect()],
}
save_json("part6_anomalies.json", graph_summary)

# %% [markdown]
# ## 5. Visualisation d'un sous-graphe suspect (networkx)

# %%
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx

ring = sorted(truth["circular_transfers"][0])
collector = truth["collectors"][0]
panels = [
    (f"Appareil partagé {true_device}\n({len(true_dev_wallets)} comptes -> 1 appareil)",
     edges.filter((F.col("relationship") == "USES_DEVICE") & (F.col("dst") == true_device)), true_device, "star"),
    (f"Transferts circulaires\n{' -> '.join(ring)} -> {ring[0]}",
     edges.filter((F.col("relationship") == "TRANSFERS_TO") & F.col("src").isin(ring) & F.col("dst").isin(ring)),
     None, "ring"),
    (f"Compte collecteur {collector}\n(nombreux petits virements entrants)",
     edges.filter((F.col("relationship") == "TRANSFERS_TO") & (F.col("dst") == collector)), collector, "star"),
]
fig, axes = plt.subplots(1, 3, figsize=(18, 6.5))
for ax, (title, df, hub, layout) in zip(axes, panels):
    pdf = df.toPandas()
    G = nx.DiGraph()
    for r in pdf.itertuples():
        G.add_edge(r.src, r.dst, n=r.tx_count, amount=r.total_amount)
    if layout == "ring":
        pos = nx.circular_layout(G)
        nx.draw_networkx_edge_labels(G, pos, ax=ax, font_size=8, edge_labels={
            (u, v): f"{d['n']} vir.\n{d['amount']:,.0f} MAD" for u, v, d in G.edges(data=True)})
        labels = {n: n for n in G.nodes}
    else:
        pos = nx.shell_layout(G, nlist=[[hub], [n for n in G.nodes if n != hub]])
        labels = {hub: hub}
    colors = ["#d62728" if n == hub or layout == "ring" else "#1f77b4" for n in G.nodes]
    sizes = [900 if n == hub or layout == "ring" else 120 for n in G.nodes]
    nx.draw_networkx_nodes(G, pos, ax=ax, node_color=colors, node_size=sizes)
    nx.draw_networkx_edges(G, pos, ax=ax, arrows=True, arrowsize=12, alpha=0.6, edge_color="#555",
                           node_size=sizes, connectionstyle="arc3,rad=0.1" if layout == "ring" else "arc3")
    nx.draw_networkx_labels(G, pos, ax=ax, labels=labels, font_size=9,
                            font_color="black", verticalalignment="bottom")
    ax.set_title(title, fontsize=11)
    ax.axis("off")
fig.suptitle("Structures inhabituelles détectées (signaux à investiguer, pas des preuves de fraude)", fontsize=13)
png = os.path.join(RESULTS_DIR, "part6_suspicious_subgraph.png")
plt.savefig(png, dpi=130, bbox_inches="tight")
print("->", png)

# %%
spark.stop()
