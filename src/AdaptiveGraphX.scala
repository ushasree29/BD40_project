import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.graphx._
import org.apache.spark.scheduler._
import org.apache.spark.storage.StorageLevel
import java.lang.management.ManagementFactory
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import com.clearspring.analytics.stream.cardinality.HyperLogLog
import scala.collection.mutable
import scala.util.control.NonFatal

/** BD-40: adaptive checkpointing and partition selection for iterative GraphX jobs.
  * Modes: baseline | fixed | adaptive | rebalance | full | sketch | sketch-full */
object AdaptiveGraphX {
  val level = StorageLevel.MEMORY_AND_DISK
  val checkpointModes = Set("fixed", "adaptive", "full", "sketch-full")
  val partitionStrategies = Vector(
    "EdgePartition2D" -> PartitionStrategy.EdgePartition2D,
    "RandomVertexCut" -> PartitionStrategy.RandomVertexCut,
    "EdgePartition1D" -> PartitionStrategy.EdgePartition1D)

  class ShuffleListener extends SparkListener {
    val bytes = new AtomicLong(0)
    val readBytes = new AtomicLong(0)
    val searchBytes = new AtomicLong(0)
    private val searchStages = mutable.HashSet.empty[Int]

    override def onStageSubmitted(stage: SparkListenerStageSubmitted): Unit = {
      if (Option(stage.properties).exists(_.getProperty("bd40.phase") == "partition-search"))
        searchStages += stage.stageInfo.stageId
    }

    override def onStageCompleted(stage: SparkListenerStageCompleted): Unit = {
      searchStages -= stage.stageInfo.stageId
    }

    override def onTaskEnd(t: SparkListenerTaskEnd): Unit =
      if (t.taskMetrics != null) {
        val written = t.taskMetrics.shuffleWriteMetrics.bytesWritten
        bytes.addAndGet(written)
        readBytes.addAndGet(t.taskMetrics.shuffleReadMetrics.totalBytesRead)
        if (searchStages(t.stageId)) searchBytes.addAndGet(written)
      }
  }

  class HeapSampler {
    private val peak = new AtomicLong(0)
    private val timer = Executors.newSingleThreadScheduledExecutor()
    private val sample: Runnable = () => {
      val used = ManagementFactory.getMemoryMXBean.getHeapMemoryUsage.getUsed
      peak.accumulateAndGet(used, (old, current) => math.max(old, current))
    }
    timer.scheduleAtFixedRate(sample, 0, 20, TimeUnit.MILLISECONDS)
    def stop(): Double = {
      timer.shutdown()
      sample.run()
      peak.get / 1048576.0
    }
  }

  def secs[A](f: => A): (A, Double) = { val s = System.nanoTime; val r = f; (r, (System.nanoTime - s) / 1e9) }

  /** Checkpoint when the work that would be recomputed after a failure has grown large
    * compared with the measured checkpoint cost, or lineage is too deep. */
  class Policy(mode: String, k: Int, budget: Double, minGap: Int, maxDepth: Int) {
    require(k > 0 && budget > 0 && budget <= 1 && minGap > 0 && maxDepth >= minGap)
    var since = 0; var work = 0.0; var cost = -1.0; var count = 0; var maxAge = 0
    def due(): Boolean = mode match {
      case "fixed" => since + 1 >= k
      case "adaptive" | "full" | "sketch-full" =>
        since + 1 >= maxDepth || (since + 1 >= minGap && (cost < 0 || work >= cost / budget))
      case _ => false
    }
    def step(t: Double, checkpointSeconds: Option[Double]): Unit = checkpointSeconds match {
      case Some(elapsed) =>
        cost = if (cost < 0) elapsed else 0.5 * (cost + elapsed)
        since = 0; work = 0; count += 1
      case None =>
        since += 1; work += t
        maxAge = math.max(maxAge, since)
    }
  }

  private def layoutScore(counts: Iterable[Long], copies: Long, vertices: Long): (Double, Double) = {
    val mean = counts.sum.toDouble / counts.size
    val skew = if (mean == 0) 1.0 else counts.max / mean
    (skew, if (vertices == 0) 0.0 else copies.toDouble / vertices)
  }

  /** Partition skew = largest edge partition / mean. Replication = vertex copies per vertex. */
  def quality(g: Graph[_, Int], vertices: Long): (Double, Double) = {
    val s = g.edges.mapPartitions { it =>
      val ids = scala.collection.mutable.HashSet[Long](); var n = 0L
      it.foreach { e => ids += e.srcId; ids += e.dstId; n += 1 }
      Iterator((n, ids.size.toLong))
    }.collect()
    layoutScore(s.map(_._1).toVector, s.map(_._2).sum, vertices)
  }

  /** Try each partitioner once and keep the one with the lowest skew * replication. */
  def rebalance(g: Graph[Int, Int], parts: Int): (Graph[Int, Int], String) = {
    val options = Vector("original" -> None) ++ partitionStrategies.map {
      case (name, strategy) => name -> Some(strategy)
    }
    val vertices = g.numVertices
    var selected = g
    var selectedName = "original"
    var bestScore = Double.PositiveInfinity
    options.foreach { case (name, strategy) =>
      val candidate = strategy.map(p => g.partitionBy(p, parts)).getOrElse(g).persist(level)
      val (skew, rep) = quality(candidate, vertices)
      println(s"PARTITIONER,$name,$skew,$rep")
      val score = skew * rep
      if (score < bestScore) {
        if (selected ne g) selected.unpersist(blocking = true)
        selected = candidate
        selectedName = name
        bestScore = score
      } else candidate.unpersist(blocking = true)
    }
    if (selected ne g) {
      selected.vertices.count()
      g.unpersist(blocking = true)
    }
    (selected, selectedName)
  }

  private class PartitionSketch extends Serializable {
    var edges = 0L
    val endpoints = new HyperLogLog(10)

    def add(sourceHash: Long, destinationHash: Long): Unit = {
      edges += 1
      endpoints.offerHashed(sourceHash)
      endpoints.offerHashed(destinationHash)
    }

    def merge(other: PartitionSketch): PartitionSketch = {
      edges += other.edges
      endpoints.addAll(other.endpoints)
      this
    }
  }

  // Avalanche vertex IDs before feeding them to the cardinality sketches.
  private def sketchHash(id: Long): Long = {
    val salted = id - 7046029254386353131L
    val first = (salted ^ (salted >>> 30)) * -4658895280553007687L
    val second = (first ^ (first >>> 27)) * -7723592293110705685L
    second ^ (second >>> 31)
  }

  /** Profile every candidate without shuffling its edges. Only materialize the best forecast. */
  def sketchRebalance(g: Graph[Int, Int], parts: Int, vertices: Long, minGain: Double):
      (Graph[Int, Int], String) = {
    val indexedStrategies = partitionStrategies.map(_._2).zipWithIndex
    val originalParts = g.edges.getNumPartitions
    val stats = g.edges.mapPartitionsWithIndex { (original, edges) =>
      val local = mutable.Map.empty[(Int, Int), PartitionSketch]
      edges.foreach { edge =>
        val sourceHash = sketchHash(edge.srcId)
        val destinationHash = sketchHash(edge.dstId)
        local.getOrElseUpdate((0, original), new PartitionSketch).add(sourceHash, destinationHash)
        indexedStrategies.foreach { case (strategy, index) =>
          // GraphX passes strategy IDs through a HashPartitioner with nonnegative modulo.
          val destination = Math.floorMod(strategy.getPartition(edge.srcId, edge.dstId, parts), parts)
          local.getOrElseUpdate((index + 1, destination), new PartitionSketch)
            .add(sourceHash, destinationHash)
        }
      }
      local.iterator
    }.reduceByKey((a, b) => a.merge(b)).map { case ((layout, _), summary) =>
      (layout, (summary.edges, summary.edges, summary.endpoints.cardinality()))
    }.reduceByKey { (a, b) =>
      (a._1 + b._1, math.max(a._2, b._2), a._3 + b._3)
    }.collectAsMap()

    val names = Vector("original") ++ partitionStrategies.map(_._1)
    val scores = names.indices.map { index =>
      val (edges, largest, copies) = stats.getOrElse(index, (0L, 0L, 0L))
      val partitions = if (index == 0) originalParts else parts
      val skew = if (edges == 0) 1.0 else largest.toDouble * partitions / edges
      val replication = copies.toDouble / vertices
      println(s"PARTITION_ESTIMATE,${names(index)},$skew,$replication")
      skew * replication
    }
    val best = scores.indices.minBy(scores)
    if (best == 0 || scores(best) >= scores.head * (1.0 - minGain)) return (g, "original")

    val (name, strategy) = partitionStrategies(best - 1)
    val candidate = g.partitionBy(strategy, parts).persist(level)
    val (originalSkew, originalRep) = quality(g, vertices)
    val (candidateSkew, candidateRep) = quality(candidate, vertices)
    println(s"PARTITIONER,original,$originalSkew,$originalRep")
    println(s"PARTITIONER,$name,$candidateSkew,$candidateRep")
    if (candidateSkew * candidateRep < originalSkew * originalRep * (1.0 - minGain)) {
      candidate.vertices.count()
      g.unpersist(blocking = true)
      (candidate, name)
    } else {
      candidate.unpersist(blocking = true)
      (g, "original")
    }
  }

  /** Superstep loop shared by all modes, so only the policy differs. */
  def iterate[V: scala.reflect.ClassTag](
      start: Graph[V, Int], maxIter: Int, p: Policy,
      send: EdgeContext[V, Int, V] => Unit, merge: (V, V) => V,
      update: (V, Option[V]) => V, untilStable: Boolean, fields: TripletFields,
      times: scala.collection.mutable.ArrayBuffer[Double]): Graph[V, Int] = {
    var g = start.persist(level)
    g.vertices.count(); g.edges.count()
    var i = 0; var changed = 1L
    while (i < maxIter && changed > 0) {
      val ck = p.due()
      val ((next, checkpointCost), t) = secs {
        val msgs = g.aggregateMessages[V](send, merge, fields)
        val updated = g.outerJoinVertices(msgs)((_, old, m) => update(old, m)).persist(level)
        updated.vertices.count()
        updated.edges.count()
        if (untilStable)
          changed = g.vertices.innerJoin(updated.vertices) { (_, a, b) => a != b }.filter(_._2).count()
        // Spark normally checkpoints on the first action. A fresh graph view allows writing
        // already-materialized state via explicit checkpoint jobs and measuring their cost.
        if (ck && changed > 0 && i + 1 < maxIter) {
          val (snapshot, elapsed) = secs {
            val copy = updated.mapVertices[V]((_, value) => value).mapEdges(_.attr).persist(level)
            copy.checkpoint()
            copy.vertices.count()
            copy.edges.count()
            require(copy.isCheckpointed, "Spark did not materialize the graph checkpoint")
            copy
          }
          updated.unpersist(blocking = false)
          (snapshot, Some(elapsed))
        } else (updated, None)
      }
      g.unpersist(blocking = false)
      g = next; i += 1
      p.step(t, checkpointCost); times += t
      println(s"ITER,$i,$t,${checkpointCost.isDefined},${checkpointCost.getOrElse(0.0)},${p.since}," +
        (if (untilStable) changed.toString else ""))
    }
    if (untilStable && changed > 0) throw new IterationLimit
    g
  }

  class IterationLimit extends RuntimeException("Iteration cap reached before convergence")

  def load(sc: SparkContext, spec: String, parts: Int): Graph[Int, Int] = spec.split(":", 3) match {
    case Array("grid", n) => // road-network stand-in: high diameter
      val side = n.toInt
      require(side > 0, "Grid side must be positive")
      val ids = sc.range(0L, side.toLong * side, 1, parts)
      val edges = ids.flatMap { v =>
        val r = v / side; val c = v % side
        (if (c + 1 < side) Seq(Edge(v, v + 1, 1), Edge(v + 1, v, 1)) else Nil) ++
        (if (r + 1 < side) Seq(Edge(v, v + side, 1), Edge(v + side, v, 1)) else Nil)
      }
      Graph(ids.map(id => (id, 0)), edges, 0, level, level)
    case Array("rmat", v, e) => // social/web stand-in: skewed degrees
      val vertices = v.toInt
      val count = e.toLong
      require(vertices > 0 && count >= 0, "R-MAT needs positive vertices and nonnegative edges")
      val scale = 32 - Integer.numberOfLeadingZeros(vertices - 1)
      val edges = sc.range(0L, count, 1, parts).map { index =>
        val rnd = new java.util.Random(42L ^ (index * -7046029254386353131L))
        var src = 0L; var dst = 0L
        for (_ <- 0 until scale) {
          val x = rnd.nextDouble
          src = src * 2 + (if (x >= 0.60) 1 else 0) // quadrants .45 .15 .15 .25
          dst = dst * 2 + (if ((x >= 0.45 && x < 0.60) || x >= 0.75) 1 else 0)
        }
        Edge(src % vertices, dst % vertices, 1)
      }
      val ids = sc.range(0L, vertices, 1, parts).map(id => (id, 0))
      Graph(ids, edges, 0, level, level)
    case _ if spec.startsWith("dimacs:") =>
      val edges = sc.textFile(spec.stripPrefix("dimacs:"), parts).map(_.trim)
        .filter(_.startsWith("a ")).map { line =>
          val columns = line.split("\\s+")
          Edge(columns(1).toLong, columns(2).toLong, 1)
        }
      Graph.fromEdges(edges, 0, level, level)
    case _ => GraphLoader.edgeListFile(sc, spec, false, parts, level, level)
  }

  def fingerprint(vertices: VertexRDD[Long]): String = {
    val hash = vertices.map { case (id, value) =>
      val mixed = (id * -7046029254386353131L) ^ java.lang.Long.rotateLeft(value, 29)
      val scrambled = (mixed ^ (mixed >>> 33)) * -49064778989728563L
      scrambled ^ (scrambled >>> 33)
    }.fold(0L)(_ + _)
    java.lang.Long.toUnsignedString(hash, 16)
  }

  def main(args: Array[String]): Unit = {
    val a = args.grouped(2).map(x => x(0).stripPrefix("--") -> x(1)).toMap
    val mode = a.getOrElse("mode", "full"); val algo = a.getOrElse("algo", "pagerank")
    val input = a.getOrElse("input", "grid:30"); val parts = a.getOrElse("parts", "8").toInt
    val maxIter = a.getOrElse("iters", "20").toInt
    val minGain = a.getOrElse("min-gain", "0.05").toDouble
    require(Set("baseline", "fixed", "adaptive", "rebalance", "full", "sketch", "sketch-full")(mode),
      s"bad mode $mode")
    require(parts > 0 && maxIter > 0)
    require(minGain >= 0 && minGain < 1)
    val policy = new Policy(mode, a.getOrElse("k", "5").toInt, a.getOrElse("budget", "0.2").toDouble,
      a.getOrElse("mingap", "3").toInt, a.getOrElse("maxdepth", "15").toInt)
    val conf = new SparkConf().setAppName(s"bd40-$algo-$mode")
      .setIfMissing("spark.cleaner.referenceTracking.cleanCheckpoints", "true")
    val sc = new SparkContext(conf)
    sc.setLogLevel("ERROR")
    val listener = new ShuffleListener; sc.addSparkListener(listener)
    val times = scala.collection.mutable.ArrayBuffer[Double]()
    var error = ""; var partitioner = "original"; var check = ""; var result = ""
    var vertices = 0L; var edges = 0L; var setup = 0.0; var searchTime = 0.0
    val heap = new HeapSampler
    val t0 = System.nanoTime
    try {
      if (checkpointModes(mode))
        sc.setCheckpointDir(a.getOrElse("ckdir", "/tmp/bd40-ck"))
      var g = load(sc, input, parts)
      vertices = g.numVertices
      edges = g.numEdges
      require(vertices > 0, "Input contains no vertices")
      if (Set("rebalance", "full", "sketch", "sketch-full")(mode)) {
        sc.setLocalProperty("bd40.phase", "partition-search")
        val ((selected, name), elapsed) = try secs {
          if (mode == "sketch" || mode == "sketch-full")
            sketchRebalance(g.persist(level), parts, vertices, minGain)
          else rebalance(g.persist(level), parts)
        } finally sc.setLocalProperty("bd40.phase", null)
        g = selected
        partitioner = name
        searchTime = elapsed
      }
      setup = (System.nanoTime - t0) / 1e9
      algo match {
        case "pagerank" =>
          val init = g.outerJoinVertices(g.outDegrees)((_, _, d) => d.getOrElse(0))
            .mapVertices((_, d) => (1.0, d, 0.0))
          val r = iterate[(Double, Int, Double)](init, maxIter, policy,
            c => { c.sendToDst((0.0, 0, c.srcAttr._1 / c.srcAttr._2)) },
            (x, y) => (0.0, 0, x._3 + y._3),
            (v, m) => (0.15 + 0.85 * m.map(_._3).getOrElse(0.0), v._2, 0.0),
            false, TripletFields.Src, times)
          val moments = r.vertices.map { case (id, (rank, _, _)) =>
            (rank, rank * (1L + Math.floorMod(id * -7046029254386353131L, 65521L)))
          }.fold((0.0, 0.0)) { (a, b) => (a._1 + b._1, a._2 + b._2) }
          result = moments._1.toString
          check = moments._2.toString
        case "cc" =>
          val r = iterate[Long](g.mapVertices((id, _) => id), maxIter, policy,
            c => { if (c.srcAttr < c.dstAttr) c.sendToDst(c.srcAttr)
                   else if (c.dstAttr < c.srcAttr) c.sendToSrc(c.dstAttr) },
            math.min(_, _), (v, m) => m.map(math.min(v, _)).getOrElse(v),
            true, TripletFields.All, times)
          check = fingerprint(r.vertices)
          result = r.vertices.map(_._2).distinct().count().toString
        case "sssp" =>
          val src = a.get("source").map(_.toLong).getOrElse(g.vertices.map(_._1).min())
          require(g.vertices.lookup(src).nonEmpty, s"SSSP source $src is absent")
          val inf = Long.MaxValue
          val r = iterate[Long](g.mapVertices((id, _) => if (id == src) 0L else inf), maxIter, policy,
            c => { if (c.srcAttr < inf) c.sendToDst(c.srcAttr + 1L) },
            math.min(_, _), (v, m) => m.map(math.min(v, _)).getOrElse(v),
            true, TripletFields.Src, times)
          check = fingerprint(r.vertices)
          result = r.vertices.map(_._2).filter(_ < inf).count().toString
        case other => sys.error(s"unknown algorithm $other")
      }
    } catch {
      case e: IterationLimit => error = "IterationLimit"; System.err.println(e.getMessage)
      case e @ (_: OutOfMemoryError | _: StackOverflowError) =>
        error = e.getClass.getSimpleName; e.printStackTrace()
      case NonFatal(e) => error = e.getClass.getSimpleName; e.printStackTrace()
    }
    val total = (System.nanoTime - t0) / 1e9
    val peak = heap.stop()
    sc.stop() // drains Spark's asynchronous task metrics before publishing the result
    val mean = if (times.isEmpty) 0.0 else times.sum / times.size
    println(s"RESULT,${error.isEmpty},${times.size},$total,$mean,$peak," +
      s"${listener.bytes.get / 1048576.0},${policy.count},$partitioner,$check,$error," +
      s"${listener.readBytes.get / 1048576.0},${policy.maxAge},$vertices,$edges,$setup,$result," +
      s"$searchTime,${listener.searchBytes.get / 1048576.0}")
  }
}
