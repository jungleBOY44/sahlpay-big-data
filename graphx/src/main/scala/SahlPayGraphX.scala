// Partie 6b — GraphX (Scala) sur le même graphe que GraphFrames.
// Entrée  : lake/gold/graph_model/{vertices,edges} (exportés par jobs/part6_graphframes.py)
// Sortie  : lake/gold/graphx/{vertex_ids,degrees_transfers,components_transfers,components_devices,pagerank_transfers,timings}
//
// Lancement (sans sbt) :  bash scripts/run_graphx.sh
//   -> spark-shell -i ce fichier, puis SahlPayGraphX.main(Array())
// Lancement (avec sbt) :  cd graphx && sbt package
//   -> spark-submit --class SahlPayGraphX target/scala-2.12/sahlpay-graphx_2.12-1.0.jar
//
// Pas de "package" : le fichier doit pouvoir être chargé tel quel dans spark-shell.
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession, functions => F}
import scala.collection.mutable

object SahlPayGraphX {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("SahlPay-P6-GraphX").getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val lake  = sys.env.getOrElse("LAKE", "s3a://lake")
    val model = s"$lake/gold/graph_model"
    val out   = s"$lake/gold/graphx"
    val timings = mutable.LinkedHashMap[String, Double]()

    def timed[T](label: String)(block: => T): T = {
      val t0 = System.nanoTime()
      val result = block
      val dt = (System.nanoTime() - t0) / 1e9
      timings(label) = dt
      println(f"[timing] $label: $dt%.2f s")
      result
    }

    // ------------------------------------------------------------------ 1. Lecture des tables Parquet
    val vdf = spark.read.parquet(s"$model/vertices")
    val edf = spark.read.parquet(s"$model/edges")

    // ------------------------------------------------------------------ 2. VertexId numérique unique (Long)
    // zipWithIndex sur les identifiants triés : déterministe d'une exécution à l'autre pour un même graphe.
    val idMap: DataFrame = timed("vertex_ids") {
      val m = vdf.select("id").distinct().orderBy("id").rdd
        .map(_.getString(0)).zipWithIndex()
        .toDF("id", "vid").cache()
      m.count()
      m
    }
    idMap.write.mode("overwrite").parquet(s"$out/vertex_ids")

    // ------------------------------------------------------------------ 3. Graph(verticesRDD, edgesRDD)
    // attribut sommet : (identifiant métier, type) ; attribut arête : (relation, nb tx, montant total)
    val verticesRDD: RDD[(VertexId, (String, String))] = vdf.join(idMap, "id")
      .select("vid", "id", "type").rdd
      .map(r => (r.getLong(0), (r.getString(1), r.getString(2))))

    val srcIds = idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "src_vid")
    val dstIds = idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dst_vid")
    val edgesRDD: RDD[Edge[(String, Long, Double)]] = edf.join(srcIds, "src").join(dstIds, "dst")
      .select("src_vid", "dst_vid", "relationship", "tx_count", "total_amount").rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), (r.getString(2), r.getLong(3), r.getDouble(4))))

    val graph = timed("graph_build") {
      val g = Graph(verticesRDD, edgesRDD).cache()
      println(s"Graphe complet : ${g.vertices.count()} sommets, ${g.edges.count()} arêtes")
      g
    }

    // Sous-graphe des transferts : sommets wallets, arêtes TRANSFERS_TO
    val transfers = graph.subgraph(
      epred = t => t.attr._1 == "TRANSFERS_TO",
      vpred = (_, attr) => attr._2 == "wallet").cache()
    println(s"Graphe des transferts : ${transfers.vertices.count()} comptes, ${transfers.edges.count()} arêtes")

    val names = verticesRDD.mapValues(_._1)   // vid -> identifiant métier

    // ------------------------------------------------------------------ 4a. degrees / inDegrees / outDegrees
    val degreesDF = timed("degrees") {
      val d = transfers.vertices
        .leftOuterJoin(transfers.inDegrees).mapValues { case (attr, in) => (attr._1, in.getOrElse(0)) }
        .leftOuterJoin(transfers.outDegrees).map { case (_, ((id, in), out)) => (id, in, out.getOrElse(0), in + out.getOrElse(0)) }
        .toDF("id", "inDegree", "outDegree", "degree").cache()
      d.count()
      d
    }
    println("Top 10 comptes par degré entrant (GraphX) :")
    degreesDF.orderBy(F.desc("inDegree")).show(10, truncate = false)
    degreesDF.write.mode("overwrite").parquet(s"$out/degrees_transfers")

    // ------------------------------------------------------------------ 4b. connectedComponents (transferts)
    def componentsDF(cc: Graph[VertexId, _], label: String): DataFrame = {
      val df = cc.vertices.join(names).map { case (_, (compVid, id)) => (id, compVid) }.toDF("id", "component_vid")
      val compNames = idMap.withColumnRenamed("vid", "component_vid").withColumnRenamed("id", "component")
      val sizes = df.groupBy("component_vid").agg(F.count("*").as("component_size"))
      df.join(sizes, "component_vid").join(compNames, "component_vid").select("id", "component", "component_size")
    }

    val ccTransfers = timed("connected_components_transfers") {
      val d = componentsDF(transfers.connectedComponents(), "transfers").cache()
      d.count()
      d
    }
    println("Composantes connexes du graphe des transferts (hors singletons), par taille :")
    ccTransfers.filter("component_size > 1").select("component", "component_size").distinct()
      .groupBy("component_size").count().orderBy(F.desc("component_size")).show(15)
    ccTransfers.write.mode("overwrite").parquet(s"$out/components_transfers")

    // Composantes du graphe comptes–appareils (USES_DEVICE) : grappes d'identités liées par des appareils
    val devGraph = graph.subgraph(epred = t => t.attr._1 == "USES_DEVICE",
                                  vpred = (_, attr) => attr._2 == "wallet" || attr._2 == "device")
    val ccDevices = timed("connected_components_devices") {
      val d = componentsDF(devGraph.connectedComponents(), "devices").cache()
      d.count()
      d
    }
    println("Plus grandes composantes comptes–appareils :")
    ccDevices.select("component", "component_size").distinct().orderBy(F.desc("component_size")).show(10, truncate = false)
    ccDevices.write.mode("overwrite").parquet(s"$out/components_devices")

    // ------------------------------------------------------------------ 4c. pageRank (transferts)
    val prDF = timed("pagerank_transfers") {
      val pr = transfers.pageRank(0.0001).vertices
      val d = pr.join(names).map { case (_, (rank, id)) => (id, rank) }.toDF("id", "pagerank").cache()
      d.count()
      d
    }
    println("Top 10 PageRank (graphe des transferts) :")
    prDF.orderBy(F.desc("pagerank")).show(10, truncate = false)
    prDF.write.mode("overwrite").parquet(s"$out/pagerank_transfers")

    // ------------------------------------------------------------------ temps d'exécution (comparaison avec GraphFrames)
    timings.toSeq.toDF("step", "seconds").write.mode("overwrite").parquet(s"$out/timings")
    println("Temps GraphX : " + timings.map { case (k, v) => f"$k=$v%.2fs" }.mkString(", "))
    println(s"Résultats écrits sous $out")
  }
}
