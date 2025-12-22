package org.example.flights.offline

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.feature.{StringIndexer, VectorAssembler, OneHotEncoder}
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.evaluation.{BinaryClassificationEvaluator, MulticlassClassificationEvaluator}

/**
 * 模块名称：航班延误预测 (Flight Delay Prediction)
 * 核心算法：Logistic Regression (逻辑回归)
 * 特征工程：StringIndexer + OneHotEncoder + VectorAssembler
 * 输入数据：CSV (data/flights_2007.csv)
 * 输出数据：模型文件 (models/flight_delay_lr_model)
 */
object FlightDelayPrediction {
  def main(args: Array[String]): Unit = {
    // 1. 初始化 Spark 环境
    val spark = SparkSession.builder()
      .appName("Flight Delay Prediction")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    // 2. 加载数据
    val dataPath = if (args.length > 0) args(0) else "data/flights_2007.csv"
    println(s"正在加载数据: $dataPath ...")

    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(dataPath)

    // 3. 数据预处理与特征工程
    // 3.1 过滤无效数据 & 类型转换 & 特征提取
    val cleanDF = rawDF
      .filter($"Cancelled" === 0) // 只看未取消的航班
      .select(
        col("DepDelay").cast("double"),
        col("DepTime").cast("int"), // 原始格式 HHMM
        col("Distance").cast("double"),
        col("DayOfWeek").cast("double"),
        col("UniqueCarrier"),
        col("Origin"),
        col("Dest")
      )
      .na.drop()
      .withColumn("DepHour", floor($"DepTime" / 100)) // 提取小时特征 (1430 -> 14)

    // 3.2 构建标签 (Label): 延误 > 15分钟记为 1.0 (延误)，否则 0.0 (准点)
    val dataWithLabel = cleanDF.withColumn("label", when($"DepDelay" > 15, 1.0).otherwise(0.0))

    println("数据预览 (前5行):")
    dataWithLabel.show(5)

    // 3.3 特征工程 Pipeline 组件
    // (1) StringIndexer: 字符串 -> 索引
    val carrierIndexer = new StringIndexer()
      .setInputCol("UniqueCarrier")
      .setOutputCol("CarrierIndex")
      .setHandleInvalid("keep")

    val originIndexer = new StringIndexer()
      .setInputCol("Origin")
      .setOutputCol("OriginIndex")
      .setHandleInvalid("keep")

    val destIndexer = new StringIndexer()
      .setInputCol("Dest")
      .setOutputCol("DestIndex")
      .setHandleInvalid("keep")

    // (2) OneHotEncoder: 索引 -> 独热编码 (适合逻辑回归)
    val encoder = new OneHotEncoder()
      .setInputCols(Array("CarrierIndex", "OriginIndex", "DestIndex", "DayOfWeek"))
      .setOutputCols(Array("CarrierVec", "OriginVec", "DestVec", "DayOfWeekVec"))

    // (3) VectorAssembler: 组合所有特征
    val assembler = new VectorAssembler()
      .setInputCols(Array("DepHour", "Distance", "CarrierVec", "OriginVec", "DestVec", "DayOfWeekVec"))
      .setOutputCol("features")

    // 4. 划分训练集和测试集
    val Array(trainingData, testData) = dataWithLabel.randomSplit(Array(0.7, 0.3), seed = 42L)
    println(s"训练集数量: ${trainingData.count()}, 测试集数量: ${testData.count()}")

    // 5. 构建 Pipeline
    val lr = new LogisticRegression()
      .setMaxIter(10)
      .setRegParam(0.01)
      .setElasticNetParam(0.8)
      .setLabelCol("label")
      .setFeaturesCol("features")

    val pipeline = new Pipeline()
      .setStages(Array(carrierIndexer, originIndexer, destIndexer, encoder, assembler, lr))

    // 6. 训练模型
    println("\n>>> 开始训练模型 (这可能需要几分钟)...")
    val startTime = System.nanoTime()
    val model = pipeline.fit(trainingData)
    val duration = (System.nanoTime() - startTime) / 1e9d
    println(s"模型训练完成! 耗时: $duration 秒")

    // 7. 模型评估
    println("\n>>> 在测试集上进行预测...")
    val predictions = model.transform(testData)
    
    println("预测结果示例:")
    predictions.select("UniqueCarrier", "Origin", "Dest", "DepHour", "label", "prediction", "probability")
      .show(10, false)

    // AUC 评估
    val binaryEvaluator = new BinaryClassificationEvaluator()
      .setLabelCol("label")
      .setRawPredictionCol("rawPrediction")
      .setMetricName("areaUnderROC")
    val auc = binaryEvaluator.evaluate(predictions)
    println(s"Area Under ROC (AUC): $auc")

    // 准确率评估
    val multiclassEvaluator = new MulticlassClassificationEvaluator()
      .setLabelCol("label")
      .setPredictionCol("prediction")
      .setMetricName("accuracy")
    val accuracy = multiclassEvaluator.evaluate(predictions)
    println(s"Accuracy (准确率): $accuracy")

    // 8. 保存模型
    val modelPath = "file:///home/ubuntu/flights-analysis-system-main/models/flight_delay_lr_model"
    println(s"\n>>> 正在保存模型到: $modelPath ...")
    model.write.overwrite().save(modelPath)
    println("模型保存成功!")

    spark.stop()
  }
}
