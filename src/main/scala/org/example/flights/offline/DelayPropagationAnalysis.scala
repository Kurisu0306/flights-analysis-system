package org.example.flights.offline

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * 模块名称：延误传播分析 (Delay Propagation Analysis)
 * 核心思想：基于飞机尾号 (TailNum) 追踪航班链，分析前序航班延误对后续航班的影响。
 * 
 * 分析维度：
 * 1. 传播率：前序航班延误导致当前航班延误的比例。
 * 2. 延误放大器：哪些机场容易加剧已有的延误？
 * 3. 延误恢复器：哪些机场擅长追回延误时间？
 */
object DelayPropagationAnalysis {
  def main(args: Array[String]): Unit = {
    // 1. 初始化 Spark
    val spark = SparkSession.builder()
      .appName("Delay Propagation Analysis")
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

    // 3. 数据预处理
    // 我们需要按时间顺序排列同一架飞机的航班
    // 构造一个排序用的时间字段 (Month * 1000000 + DayofMonth * 10000 + CRSDepTime) 简单模拟时间戳排序
    val cleanDF = rawDF
      .filter($"Cancelled" === 0)
      .filter($"TailNum".isNotNull && $"TailNum" =!= "") // 必须有飞机尾号才能追踪
      .select(
        $"Year", $"Month", $"DayofMonth", $"CRSDepTime",
        $"UniqueCarrier", $"TailNum", $"Origin", $"Dest",
        $"DepDelay".cast("double"), 
        $"ArrDelay".cast("double")
      )
      .withColumn("TimeSort", $"Month" * 1000000 + $"DayofMonth" * 10000 + $"CRSDepTime")

    // 4. 定义窗口函数：按飞机尾号分组，按时间排序
    val tailNumWindow = Window.partitionBy("TailNum").orderBy("TimeSort")

    // 5. 获取前序航班信息 (Lag)
    val chainDF = cleanDF
      .withColumn("PrevArrDelay", lag("ArrDelay", 1).over(tailNumWindow)) // 前序航班到达延误
      .withColumn("PrevDest", lag("Dest", 1).over(tailNumWindow))         // 前序航班目的地
      // 校验链条完整性：当前起飞机场 == 前序到达机场
      .withColumn("IsChainValid", $"Origin" === $"PrevDest")

    // 6. 筛选出“前序航班已延误”的记录 (定义延误 > 15分钟)
    // 我们只关心那些飞机晚到了，看看它是否导致了当前航班晚走
    val delayedArrivalsDF = chainDF
      .filter($"IsChainValid" === true)
      .filter($"PrevArrDelay" > 15)

    delayedArrivalsDF.cache()

    val totalDelayedArrivals = delayedArrivalsDF.count()
    println(s"\n>>> 分析基础数据:")
    println(s"前序航班晚点到达 (>15min) 的航班总数: $totalDelayedArrivals")

    // 7. 分析指标 1: 延误传播率 (Propagation Rate)
    // 前序晚点 -> 当前也晚点起飞 (>15min)
    val propagatedDF = delayedArrivalsDF.filter($"DepDelay" > 15)
    val propagatedCount = propagatedDF.count()
    
    val propagationRate = if (totalDelayedArrivals > 0) (propagatedCount.toDouble / totalDelayedArrivals * 100) else 0.0
    
    println(s"其中导致当前航班晚点起飞 (>15min) 的数量: $propagatedCount")
    println(f"延误传播率 (Propagation Rate): $propagationRate%.2f%%")
    println(f"(这意味着：如果你的飞机晚到了，有 $propagationRate%.2f%% 的概率你也会晚点起飞)")

    // 8. 分析指标 2: 机场延误处理能力 (Amplifiers vs Absorbers)
    // 计算 "新增延误" (Added Delay) = 当前起飞延误 - 前序到达延误
    // 正值表示延误加剧 (Amplifier)，负值表示延误被追回 (Absorber)
    val airportImpactDF = delayedArrivalsDF
      .withColumn("AddedDelay", $"DepDelay" - $"PrevArrDelay")
      .groupBy("Origin")
      .agg(
        avg("AddedDelay").alias("AvgAddedDelay"),
        count("*").alias("FlightCount")
      )
      .filter($"FlightCount" > 50) // 过滤掉小机场，只看样本量足够的
      .cache()

    println("\n>>> 延误放大器 (Top 10 Delay Amplifiers):")
    println("这些机场倾向于让原本晚点的飞机变得更晚")
    airportImpactDF.orderBy(desc("AvgAddedDelay")).show(10)

    println("\n>>> 延误恢复器 (Top 10 Delay Absorbers):")
    println("这些机场擅长在过站期间追回时间 (Turnaround Recovery)")
    airportImpactDF.orderBy("AvgAddedDelay").show(10)

    spark.stop()
  }
}
