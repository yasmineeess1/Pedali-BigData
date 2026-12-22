// Pedali — Partie 6 — Analyse GraphX (Spark 3.5.x, Scala 2.12)
// Lancement (depuis le conteneur pedali-jupyter, session PySpark arrêtée) :
//   spark-shell --master spark://spark-master:7077 \
//     --conf spark.driver.host=pedali-jupyter --conf spark.driver.bindAddress=0.0.0.0 \
//     --conf spark.ui.port=4050 -i /home/spark/GraphXAnalysis.scala
// Entrées  : lake/gold/graph_analysis/graphx/{vertices,edges}  (écrites par le notebook)
// Sorties  : lake/gold/graph_analysis/graphx_results  (partitionné par city, result_type)
//            lake/gold/graph_analysis/graphx_timings

import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

val BASE       = "/home/spark/lake/gold/graph_analysis"
val RESET_PROB = 0.15
val PR_ITER    = 10

// Gare principale par ville : à renseigner si le choix automatique ne convient pas, ex. Map("Rabat" -> "S-RAB-001")
// Sinon : première station dont zone_type contient "gare" ou "train", à défaut la station de plus fort PageRank.
val gareOverride: Map[String, String] = Map()

// ---------- Chargement ----------
val vDF = spark.read.parquet(s"$BASE/graphx/vertices")
val eDF = spark.read.parquet(s"$BASE/graphx/edges")

val vertices: RDD[(VertexId, (String, String, String, Int))] = vDF.rdd.map { r =>
  (r.getAs[Long]("vertex_id"),
   (r.getAs[String]("station_id"),
    r.getAs[String]("city"),
    Option(r.getAs[String]("zone_type")).getOrElse(""),
    Option(r.getAs[java.lang.Integer]("capacity")).map(_.intValue).getOrElse(0)))
}
val edges: RDD[Edge[Long]] = eDF.rdd.map { r =>
  Edge(r.getAs[Long]("src"), r.getAs[Long]("dst"), r.getAs[Long]("nb_trajets"))
}

val graph = Graph(vertices, edges, ("", "", "", 0)).cache()
println(s"GraphX : ${graph.numVertices} sommets / ${graph.numEdges} arêtes")

val timings = scala.collection.mutable.ArrayBuffer[(String, Double)]()
def timed[T](label: String)(f: => T): T = {
  val t0 = System.nanoTime()
  val r = f
  val s = (System.nanoTime() - t0) / 1e9
  timings += ((label, s))
  println(f"$label%-30s $s%.2f s")
  r
}

// ---------- Degrés (structurels et pondérés par nb_trajets) ----------
val (inD, outD, wIn, wOut) = timed("degrees") {
  val i  = graph.inDegrees.cache()
  val o  = graph.outDegrees.cache()
  val wi = graph.aggregateMessages[Long](c => c.sendToDst(c.attr), _ + _).cache()
  val wo = graph.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _).cache()
  i.count(); o.count(); wi.count(); wo.count()
  (i, o, wi, wo)
}

// ---------- PageRank par ville (mêmes sous-graphes que GraphFrames, même nombre d'itérations) ----------
val cities = vertices.map(_._2._2).distinct().collect().filter(c => c != null && c.nonEmpty).sorted
val pr: RDD[(VertexId, Double)] = timed("pagerank (par ville)") {
  val parts: Array[RDD[(VertexId, Double)]] = cities.map { c =>
    graph.subgraph(vpred = (_, a) => a._2 == c).staticPageRank(PR_ITER, RESET_PROB).vertices
      .asInstanceOf[RDD[(VertexId, Double)]]
  }
  val u = parts.reduce(_ union _).cache()
  u.count()
  u
}

// ---------- Composantes connexes (arêtes considérées non orientées) ----------
val cc = timed("connectedComponents") {
  val r = graph.connectedComponents().vertices.cache()
  r.count()
  r
}
val ccSize = cc.map { case (_, comp) => (comp, 1L) }.reduceByKey(_ + _)
val ccInfo = cc.map { case (id, comp) => (comp, id) }.join(ccSize)
               .map { case (comp, (id, n)) => (id, comp.toDouble, n.toDouble) }
println(s"Composantes : ${ccSize.count()} (dont ${ccSize.filter(_._2 == 1L).count()} stations isolées)")

// ---------- Plus courts chemins vers la gare principale de chaque ville ----------
val vInfo = vertices.collect()
val prMap = pr.collectAsMap()
val landmarkByCity: Map[String, VertexId] = cities.flatMap { c =>
  val inCity = vInfo.filter(_._2._2 == c)
  val manual = gareOverride.get(c).flatMap(s => inCity.find(_._2._1 == s))
  val byZone = inCity.filter { v =>
    val z = v._2._3.toLowerCase
    z.contains("gare") || z.contains("train")
  }.sortBy(_._2._1).headOption
  val byPr = inCity.sortBy(v => -prMap.getOrElse(v._1, 0.0)).headOption
  manual.orElse(byZone).orElse(byPr).map(v => c -> v._1)
}.toMap
landmarkByCity.foreach { case (c, id) =>
  println(s"Gare de référence $c : ${vInfo.find(_._1 == id).get._2._1}")
}

val sp = timed("shortestPaths (gares)") {
  val r = ShortestPaths.run(graph, landmarkByCity.values.toSeq).vertices.cache()
  r.count()
  r
}
// Distance en nombre d'arêtes vers la gare de sa propre ville ; -1 = gare inatteignable
val spOwn: RDD[(VertexId, Double)] = sp.join(vertices).map {
  case (id, (m, (_, city, _, _))) =>
    (id, landmarkByCity.get(city).flatMap(l => m.get(l)).map(_.toDouble).getOrElse(-1.0))
}

// ---------- Assemblage et export (format long, partitionné par ville et type de résultat) ----------
def dbl[T](r: RDD[(VertexId, T)], name: String)(implicit n: Numeric[T]) =
  r.map { case (id, v) => (id, n.toDouble(v)) }.toDF("vertex_id", name)

val base = vertices.map { case (id, (sid, city, _, _)) => (id, sid, city) }
                   .toDF("vertex_id", "station_id", "city")

val wide = base
  .join(dbl(inD,  "degree_in"),     Seq("vertex_id"), "left")
  .join(dbl(outD, "degree_out"),    Seq("vertex_id"), "left")
  .join(dbl(wIn,  "weighted_in"),   Seq("vertex_id"), "left")
  .join(dbl(wOut, "weighted_out"),  Seq("vertex_id"), "left")
  .join(dbl(pr,   "pagerank"),      Seq("vertex_id"), "left")
  .join(ccInfo.toDF("vertex_id", "component_id", "component_size"), Seq("vertex_id"), "left")
  .join(dbl(spOwn, "shortest_path_gare"), Seq("vertex_id"), "left")
  .na.fill(0.0, Seq("degree_in", "degree_out", "weighted_in", "weighted_out", "pagerank"))

val tidy = wide.selectExpr(
  "station_id", "city", "'all' as period",
  """stack(8,
       'degree_in', degree_in, 'degree_out', degree_out,
       'weighted_in', weighted_in, 'weighted_out', weighted_out,
       'pagerank', pagerank, 'component_id', component_id,
       'component_size', component_size, 'shortest_path_gare', shortest_path_gare
     ) as (result_type, value)""")

tidy.write.mode("overwrite").partitionBy("city", "result_type").parquet(s"$BASE/graphx_results")
timings.toSeq.toDF("algo", "seconds").write.mode("overwrite").parquet(s"$BASE/graphx_timings")

println(s"Export terminé : $BASE/graphx_results ; ${tidy.count()} lignes")
sys.exit(0)
