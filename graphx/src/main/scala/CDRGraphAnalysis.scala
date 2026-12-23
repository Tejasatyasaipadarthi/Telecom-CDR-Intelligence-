import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

object CDRGraphAnalysis {
  def main(args: Array[String]): Unit = {
    val root = if (args.length > 0) args(0) else ".."
    val spark = SparkSession.builder.appName("Project41-CDR-GraphX").getOrCreate()
    val sc = spark.sparkContext
    val edgesPath = s"$root/outputs/edges.csv"
    val featuresPath = s"$root/outputs/vertex_features.csv"
    val outputPath = s"$root/outputs/pregel_vertex_scores.csv"

    val edgeLines = sc.textFile(edgesPath)
    val edgeHeader = edgeLines.first()
    val edges: RDD[Edge[Double]] = edgeLines.filter(_ != edgeHeader).map { line =>
      val p = line.split(",", -1)
      Edge(math.abs(p(0).hashCode.toLong), math.abs(p(1).hashCode.toLong), p(2).toDouble)
    }
    val vertices: RDD[(VertexId, Double)] = edges.flatMap(e => Seq((e.srcId, 1.0), (e.dstId, 1.0))).distinct()
    val graph = Graph(vertices, edges).partitionBy(PartitionStrategy.EdgePartition2D).cache()

    // Pregel propagates and aggregates a simple neighbor-activity score for 3 supersteps.
    val scored = graph.pregel(0.0, maxIterations = 3)(
      vprog = (id, current, message) => current + message,
      sendMsg = triplet => Iterator((triplet.dstId, triplet.attr), (triplet.srcId, triplet.attr)),
      mergeMsg = (a, b) => a + b
    )

    val rows = scored.vertices.map { case (id, score) => s"$id,$score" }
    sc.parallelize(Seq("vertex_id,pregel_activity_score")).union(rows).coalesce(1).saveAsTextFile(outputPath + "_dir")
    println(s"Graph vertices: ${graph.vertices.count()}, edges: ${graph.edges.count()}")
    spark.stop()
  }
}
