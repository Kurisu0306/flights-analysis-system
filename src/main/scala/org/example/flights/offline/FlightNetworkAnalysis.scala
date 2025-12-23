package org.example.flights.offline

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

/**
 * 模块名称：航线网络分析 (Flight Network Analysis)
 * 核心技术：Spark GraphX
 * 
 * 功能：
 * 1. 构建机场-机场航线网络图
 * 2. 计算机场度中心性 (Degree Centrality) - 识别最繁忙的枢纽
 * 3. 计算 PageRank - 识别核心重要机场
 * 4. 分析航线权重 - 识别最繁忙航线
 */
object FlightNetworkAnalysis {
  def main(args: Array[String]): Unit = {
    // 1. 初始化 Spark
    val spark = SparkSession.builder()
      .appName("Flight Network Analysis")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    // 2. 加载数据
    val dataPath = if (args.length > 0) args(0) else "data/flights_2007.csv"
    println(s"正在加载数据: $dataPath ...")
    
    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(dataPath)
      .filter($"Cancelled" === 0)
      .select("Origin", "Dest")

    // 3. 构建顶点 (Vertices)
    // GraphX 需要 Long 类型的 VertexId。我们需要建立 String(机场代码) -> Long(ID) 的映射。
    val airportsDF = rawDF.select("Origin").union(rawDF.select("Dest")).distinct().toDF("Airport")
    
    // 使用 RDD zipWithIndex 生成唯一 ID
    val airportVerticesRDD: RDD[(VertexId, String)] = airportsDF.rdd
      .map(row => row.getString(0))
      .zipWithIndex()
      .map { case (airport, id) => (id, airport) }

    // 缓存顶点数据，后续频繁使用
    airportVerticesRDD.cache()
    
    // 广播映射关系以便快速查找 (Map: String -> Long)
    val airportToIdMap = airportVerticesRDD.map { case (id, name) => (name, id) }.collectAsMap()
    val airportToIdBc = spark.sparkContext.broadcast(airportToIdMap)

    println(s"构建了 ${airportVerticesRDD.count()} 个机场顶点。")

    // 4. 构建边 (Edges)
    // 边属性 (Edge Attribute) 设置为 1，表示一次航班。后续可以聚合计算航线频次。
    val edgesRDD: RDD[Edge[Int]] = rawDF.rdd.map { row =>
      val origin = row.getString(0)
      val dest = row.getString(1)
      val originId = airportToIdBc.value.getOrElse(origin, -1L)
      val destId = airportToIdBc.value.getOrElse(dest, -1L)
      Edge(originId, destId, 1)
    }.filter(e => e.srcId != -1 && e.dstId != -1)

    // 5. 构建图 (Graph)
    val graph = Graph(airportVerticesRDD, edgesRDD)

    // 6. 分析指标 1: 航线权重 (最繁忙航线)
    // 聚合平行边 (Parallel Edges)，计算两点间的航班总数
    val flightCountsGraph = graph.groupEdges((a, b) => a + b)
    
    println("\n>>> 最繁忙航线 (Top 10 Routes by Frequency):")
    val topRoutes = flightCountsGraph.triplets
      .sortBy(_.attr, ascending = false)
      .take(200) // 取前200条用于展示，增加网络密度
    
    topRoutes.take(10).foreach { triplet =>
        println(f"${triplet.srcAttr} -> ${triplet.dstAttr} : ${triplet.attr} 班次")
    }

    // 7. 分析指标 2: 度中心性 (Degree Centrality)
    // 计算每个机场的进出航班总数 (In + Out Degrees)
    val degrees: VertexRDD[Int] = flightCountsGraph.degrees
    
    println("\n>>> 最繁忙枢纽机场 (Top 10 Hubs by Degree):")
    // Join 回顶点名称以便展示
    val topHubs = degrees.join(airportVerticesRDD)
      .sortBy(_._2._1, ascending = false)
      .take(50) // 取前50个枢纽
      
    topHubs.take(10).foreach { case (id, (count, name)) =>
        println(f"$name : $count 航线连接数")
      }

    // 8. 分析指标 3: PageRank (核心重要性)
    // PageRank 不仅看连接数，还看连接对象的质量。
    println("\n>>> 计算 PageRank (这可能需要一点时间)...")
    val ranks = graph.pageRank(0.0001).vertices

    println("\n>>> 最具影响力机场 (Top 10 Airports by PageRank):")
    val topPageRank = ranks.join(airportVerticesRDD)
      .sortBy(_._2._1, ascending = false)
      .take(50) // 取前50个PageRank节点
      
    topPageRank.take(10).foreach { case (id, (rank, name)) =>
        println(f"$name : PageRank值 = $rank%.4f")
      }

    // 9. 导出数据供可视化 (JSON)
    exportToJson(topRoutes, topHubs, topPageRank, "visualization/data/network_results.json")

    spark.stop()
  }

  def exportToJson(
      routes: Array[EdgeTriplet[String, Int]], 
      hubs: Array[(VertexId, (Int, String))], 
      pageRanks: Array[(VertexId, (Double, String))],
      outputPath: String
  ): Unit = {
    import java.io._
    
    // 简单的手动 JSON 构建，避免引入额外依赖
    val routesJson = routes.map(r => s"""{"source": "${r.srcAttr}", "target": "${r.dstAttr}", "weight": ${r.attr}}""").mkString("[", ",", "]")
    val hubsJson = hubs.map { case (_, (count, name)) => s"""{"name": "$name", "value": $count}""" }.mkString("[", ",", "]")
    val ranksJson = pageRanks.map { case (_, (rank, name)) => s"""{"name": "$name", "value": $rank}""" }.mkString("[", ",", "]")
    
    val finalJson = s"""{
      "routes": $routesJson,
      "hubs": $hubsJson,
      "pageRanks": $ranksJson
    }"""
    
    val file = new File(outputPath)
    val bw = new BufferedWriter(new FileWriter(file))
    bw.write(finalJson)
    bw.close()
    println(s"\n>>> 结果已导出至: $outputPath")
  }
}
