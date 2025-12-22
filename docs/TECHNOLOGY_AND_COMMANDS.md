# 技术栈与操作指南汇总

本文档汇总了本项目（航班延误分析系统）中使用的核心技术栈以及运行各个模块所需的命令行指令。

## 1. 技术栈 (Tech Stack)

### 核心计算引擎
- **Apache Spark 3.x**: 用于大规模数据处理、SQL 分析及机器学习。
  - **Spark Core**: 基础 RDD 操作。
  - **Spark SQL**: 用于结构化数据处理（DataFrame/Dataset API）。
  - **Spark MLlib**: 用于构建航班延误预测模型（逻辑回归、特征工程）。

### 编程语言与构建工具
- **Scala 2.12**: 项目的主要开发语言。
- **Maven**: 项目构建与依赖管理工具。

### 数据存储与环境
- **Local File System**: 目前使用本地文件系统存储 CSV 数据源（通过 `file://` 协议访问）。
- **Linux (Ubuntu)**: 开发与运行环境。

---

## 2. 项目构建 (Build)

在运行任何 Spark 作业之前，需要先编译项目并打包。

```bash
# 在项目根目录下执行
mvn clean package -DskipTests
```
*说明: 该命令会清理旧的构建文件，跳过单元测试，并生成包含所有依赖的 JAR 包（位于 `target/` 目录下）。*

---

## 3. 运行指南 (Run Commands)

所有命令均假设您位于项目根目录 `/home/ubuntu/flights-analysis-system-main/`。

### 3.1 基础统计分析 (Simple Delay Analysis)
执行简单的统计分析，计算平均延误时间、各航空公司的延误率等。

```bash
spark-submit \
  --class org.example.flights.offline.SimpleDelayAnalysis \
  --master "local[*]" \
  target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar \
  file:///home/ubuntu/flights-analysis-system-main/data/flights_2007.csv
```

### 3.2 航班延误预测 (Flight Delay Prediction)
运行机器学习任务，训练逻辑回归模型来预测航班是否会延误（>15分钟）。

```bash
spark-submit \
  --class org.example.flights.offline.FlightDelayPrediction \
  --master "local[*]" \
  target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar \
  file:///home/ubuntu/flights-analysis-system-main/data/flights_2007.csv
```

**输出说明:**
- 控制台会打印模型的 **AUC (Area Under ROC)** 和 **Accuracy (准确率)**。
- 训练好的模型将保存至 `models/flight_delay_lr_model` 目录。

### 3.3 机器学习方法详解 (Machine Learning Details)

本项目使用 **逻辑回归 (Logistic Regression)** 算法来构建航班延误预测模型。这是一个经典的二分类算法，用于预测航班是否会延误（延误 > 15分钟）。

#### 1. 算法原理
- **模型选择**: 逻辑回归 (Logistic Regression)。
- **目标**: 预测二分类标签 `label` (1.0 = 延误, 0.0 = 准点)。
- **损失函数**: 逻辑损失 (Logistic Loss)。
- **优化**: 使用 Spark MLlib 的 L-BFGS 或 OWL-QN 优化器。
- **正则化**: 使用了弹性网络正则化 (ElasticNet)，结合了 L1 (Lasso) 和 L2 (Ridge) 正则化，防止过拟合。
  - `RegParam = 0.01`: 正则化参数。
  - `ElasticNetParam = 0.8`: 倾向于 L1 正则化 (0.8 L1 + 0.2 L2)，有助于特征选择（稀疏化权重）。

#### 2. 特征工程 (Feature Engineering)
为了让模型理解非数值型数据，我们构建了一个完整的特征处理 Pipeline：

1.  **标签生成 (Label Generation)**:
    -   根据 `DepDelay` (起飞延误时间) 生成。
    -   规则: `if DepDelay > 15 then 1.0 else 0.0`。

2.  **特征提取 (Feature Extraction)**:
    -   **DepHour**: 从 `DepTime` (如 1430) 提取小时部分 (14)，捕捉一天中不同时间段的拥堵情况。

3.  **类别特征处理 (Categorical Features)**:
    -   涉及字段: `UniqueCarrier` (航空公司), `Origin` (起飞地), `Dest` (目的地), `DayOfWeek` (星期几)。
    -   **StringIndexer**: 将字符串类别转换为数值索引 (例如 "AA" -> 0, "UA" -> 1)。
    -   **OneHotEncoder**: 将数值索引转换为独热编码向量 (One-Hot Vector)。
        -   *原因*: 逻辑回归是线性模型，直接使用索引值（如 1, 2, 3）会引入错误的序数关系（即 3 > 1，但航空公司之间没有大小之分）。独热编码可以消除这种偏差。

4.  **特征向量化 (VectorAssembler)**:
    -   将所有处理后的特征 (`DepHour`, `Distance`, `CarrierVec`, `OriginVec`, `DestVec`, `DayOfWeekVec`) 合并为一个单一的特征向量 `features`，供模型输入。

#### 3. 模型评估 (Evaluation)
-   **AUC (Area Under ROC)**: 衡量模型区分正负样本的能力。值越接近 1 越好。
-   **Accuracy (准确率)**: 模型预测正确的样本占总样本的比例。

#### 4. 代码逻辑概览
```scala
// 伪代码逻辑
val pipeline = new Pipeline().setStages(Array(
  carrierIndexer, originIndexer, destIndexer, // 1. 索引化
  encoder,                                    // 2. 独热编码
  assembler,                                  // 3. 向量组装
  lr                                          // 4. 逻辑回归分类器
))
val model = pipeline.fit(trainingData)        // 训练
val predictions = model.transform(testData)   // 预测
```

---

## 4. 常见问题与注意事项

1. **数据路径**: 
   由于 Hadoop 环境配置问题，我们在路径前显式添加了 `file://` 前缀，强制 Spark 使用本地文件系统而非 HDFS。
   - 示例: `file:///home/ubuntu/flights-analysis-system-main/data/flights_2007.csv`

2. **内存设置**:
   如果遇到内存不足错误，可以在 `spark-submit` 命令中添加内存参数，例如:
   `--driver-memory 2g --executor-memory 2g`

3. **重新训练**:
   如果代码发生修改，必须重新执行 `mvn clean package -DskipTests` 才能生效。

### 3.4 延误传播分析 (Delay Propagation Analysis)
分析航班延误的连锁反应，识别哪些机场容易加剧延误，哪些机场擅长追回延误。

```bash
spark-submit \
  --class org.example.flights.offline.DelayPropagationAnalysis \
  --master "local[*]" \
  target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar \
  file:///home/ubuntu/flights-analysis-system-main/data/flights_2007.csv > delay_propagation_result.txt
```

**输出说明:**
- 结果将保存到 `delay_propagation_result.txt` 文件中。
- **延误传播率**: 前序航班晚点导致当前航班也晚点的概率。
- **延误放大器 (Amplifiers)**: 平均增加延误时间最多的机场。
- **延误恢复器 (Absorbers)**: 平均减少延误时间最多的机场（负值表示追回了时间）。

### 3.5 实时流处理 (Streaming Analysis)
模拟实时航班数据流，并进行实时统计（如实时延误率、热门出发机场）。

**步骤 1: 启动数据模拟器**
打开一个新的终端窗口，运行以下脚本开始推送数据：
```bash
./simulate_stream.sh
```

**步骤 2: 启动 Spark Streaming 作业**
在原终端窗口中运行：
```bash
spark-submit \
  --class org.example.flights.streaming.SparkStreamingFlights \
  --master "local[*]" \
  target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar
```

**输出说明:**
- 控制台将每隔 5 秒输出一次当前批次的统计结果。
- 包括：本批次航班数、延误数、实时延误率、Top 5 热门机场。
