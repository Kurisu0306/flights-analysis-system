# 简单航班延误分析操作教程

本教程记录了如何运行基于 Spark 的“简单航班延误分析”任务。该任务属于基础层分析，用于快速了解数据的延误分布特征。

## 1. 功能说明

该分析程序 (`SimpleDelayAnalysis`) 主要执行以下三个统计任务：
1.  **延误时长分布**：统计不同延误区间（0-15分钟 / 15-60分钟 / >60分钟）的航班数量及占比。
2.  **机场延误率**：计算最繁忙 Top 10 机场的延误率（延误定义为起飞延误 > 15分钟）。
3.  **航司延误率**：计算各航空公司的延误率并排序。

**源码位置**：`src/main/scala/org/example/flights/offline/SimpleDelayAnalysis.scala`

---

## 2. 编译项目

在运行 Spark 任务之前，需要先将 Scala 代码编译打包成 JAR 文件。

**步骤：**

1.  进入项目根目录：
    ```bash
    cd /home/ubuntu/flights-analysis-system-main
    ```

2.  执行 Maven 编译命令（跳过测试以加快速度）：
    ```bash
    mvn clean package -DskipTests
    ```

**预期结果：**
当看到 `BUILD SUCCESS` 字样时，说明编译成功。
编译生成的 JAR 包位于：`target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar`

---

## 3. 运行分析

使用 `spark-submit` 命令提交任务。

> **注意**：为了方便演示，我们使用 `local[*]` 模式（单机多线程）运行，并强制读取本地文件系统（使用 `file://` 前缀），无需启动 Hadoop/HDFS。

**执行命令：**

```bash
spark-submit \
  --class org.example.flights.offline.SimpleDelayAnalysis \
  --master "local[*]" \
  target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar \
  file:///home/ubuntu/flights-analysis-system-main/data/flights_2007.csv
```

---

## 4. 查看分析结果

### 方式一：直接在终端查看
默认情况下，Spark 会将分析结果（表格）直接打印在**终端屏幕（控制台）**上。你需要向上滚动终端日志，在大量的 Spark 日志中找到类似下面的表格输出。

### 方式二：保存到文件（推荐）
由于 Spark 日志很多，容易淹没结果。建议将结果重定向到一个文本文件中查看。

**命令：**
```bash
spark-submit \
  --class org.example.flights.offline.SimpleDelayAnalysis \
  --master "local[*]" \
  target/flights-1.0-SNAPSHOT-jar-with-dependencies.jar \
  file:///home/ubuntu/flights-analysis-system-main/data/flights_2007.csv > result.txt
```

运行完成后，使用编辑器打开 `result.txt` 或使用 `cat` 命令查看：
```bash
cat result.txt
```

---

## 5. 结果示例

运行成功后，你将看到如下格式的数据：

**分析 1: 延误时长分布**
```text
+----------+------+----------+
|DelayLevel| count|Percentage|
+----------+------+----------+
|  0-15 min|434019|     79.54|
| 15-60 min| 78860|     14.45|
|  > 60 min| 32810|      6.01|
+----------+------+----------+
```

**分析 2: 各机场延误率 (Top 10)**
```text
+------+------------+--------------+---------+
|Origin|TotalFlights|DelayedFlights|DelayRate|
+------+------------+--------------+---------+
|   ORD|       29830|          9588|    32.14|
|   ATL|       24378|          5840|    23.96|
|   DFW|       23205|          6570|    28.31|
...
```

**分析 3: 各航司延误率**
```text
+-------------+------------+--------------+---------+
|UniqueCarrier|TotalFlights|DelayedFlights|DelayRate|
+-------------+------------+--------------+---------+
|           B6|        3062|          1127|    36.81|
|           EV|       21523|          6185|    28.74|
...
```
