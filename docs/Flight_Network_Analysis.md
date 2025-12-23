# 航线网络分析模块 (Flight Network Analysis)

## 1. 模块概述 (Overview)
本模块利用 **Spark GraphX** 图计算框架，对大规模航班数据进行深度网络分析。通过将机场建模为顶点、航线建模为边，构建全美航空网络图，并应用图算法识别核心枢纽机场、关键航线以及网络的整体结构特征。

最终结果通过 Python + ECharts 进行可视化展示。当前项目已将网络可视化集成到主可视化服务中（`visualization/app.py`），可直接在主界面 Tab 中查看。

## 2. 技术架构 (Architecture)

整个处理流程分为 **离线计算** 和 **数据可视化** 两个阶段：

```mermaid
graph LR
    A[原始数据 flights_2007.csv] -->|Spark 读取| B(Spark GraphX 计算核心)
    B -->|构建图| C{图算法分析}
    C -->|PageRank| D[核心影响力分析]
    C -->|Degree Centrality| E[繁忙枢纽分析]
    C -->|Edge Weight| F[热门航线分析]
    D & E & F -->|导出 JSON| G[network_results.json]
    G -->|读取| H[Python 可视化服务]
    H -->|渲染| I[ECharts 交互式网络图]
```

### 涉及技术栈
- **计算引擎**: Apache Spark GraphX (Scala)
- **算法**: PageRank, Degree Centrality (度中心性)
- **数据存储**: JSON (作为中间交换格式)
- **可视化**: Python (Flask), ECharts (前端图表库)

## 3. 核心文件说明 (Key Files)

| 文件路径 | 类型 | 说明 |
|---------|------|------|
| `src/main/scala/org/example/flights/offline/FlightNetworkAnalysis.scala` | Scala | **核心计算代码**。负责构建图、运行 PageRank 算法、计算度中心性，并将结果导出为 JSON。 |
| `visualization/network_viz.py` | Python | （可选）独立可视化服务（历史版本）。推荐使用 `visualization/app.py` 的 `/network` 路由，在主界面中查看。 |
| `visualization/data/network_results.json` | JSON | **结果数据文件**。Spark 运行生成的中间文件，包含节点（机场）和边（航线）的详细信息。 |
| `data/flights_2007.csv` | CSV | **输入数据源**。包含航班起降、机场代码等原始信息。 |

## 4. 详细执行步骤 (Execution Guide)

请按照以下步骤执行完整的分析流程。

### 第一步：环境准备与编译
确保你位于项目根目录，并且已经安装了 Maven 和 Spark。

```bash
# 1. 进入项目根目录
cd /home/ubuntu/flights_analysis_system

# 2. 清理并编译项目 (跳过测试以加快速度)
mvn clean package -DskipTests
```
*成功标志*: 终端显示 `BUILD SUCCESS`。

### 第二步：运行 Spark 图计算任务
提交 Spark 作业，进行大规模图计算。

```bash
# 提交 Spark 任务
# --class: 指定主类
# --master: 指定运行模式 (local[*] 表示使用所有本地核心)
spark-submit \
  --class org.example.flights.offline.FlightNetworkAnalysis \
  --master local[*] \
  target/flights-1.0-SNAPSHOT.jar \
  file://$(pwd)/data/flights_2007.csv
```

**执行过程解析**:
1.  **数据加载**: Spark 读取 CSV 文件，提取 `Origin` (起飞机场) 和 `Dest` (降落机场)。
2.  **图构建**: 
    *   **顶点 (Vertices)**: 提取所有唯一机场代码，建立 `String -> Long` 的 ID 映射。
    *   **边 (Edges)**: 聚合相同起降机场的航班，计算航线频次作为边的权重。
3.  **算法执行**:
    *   **PageRank**: 迭代计算每个机场的权威值 (Rank)，识别核心枢纽。
    *   **度计算**: 统计每个机场的连接数。
4.  **数据导出**: 提取 Top 200 繁忙航线和 Top 50 核心机场，保存到 `visualization/data/network_results.json`。

### 第三步：启动可视化服务
推荐启动主可视化服务（包含在线实时 + 离线/时空 + 网络 Tab）。

```bash
cd visualization
pip install -r requirements.txt
python app.py
```

### 第四步：查看结果
打开浏览器访问 `http://<服务器IP>:5000/`，切换到“航线网络”Tab 查看结果（对应 `/network` 页面）。

## 5. 可视化解读 (Visualization Details)

打开网页后，你将看到一个动态的力导向图 (Force-Directed Graph)：

1.  **节点 (机场)**:
    *   **大小**: 代表 **PageRank 值**。节点越大，说明该机场在网络中的核心地位越高（不仅仅是航班多，而是连接了其他重要机场）。
    *   **颜色**: 
        *   <span style="color:#ff4444">红色</span>: 核心枢纽 (PageRank Top 5)
        *   <span style="color:#ffbb33">橙色</span>: 重要机场 (PageRank Top 10)
        *   <span style="color:#00ccff">蓝色</span>: 普通机场
    *   **标签**: 显示机场代码 (如 ORD, ATL)。

2.  **连线 (航线)**:
    *   **粗细**: 代表 **航线频次**。线条越粗，表示两个机场之间的航班往来越密集。
    *   **箭头**: 表示航线方向。

3.  **交互功能**:
    *   **悬停**: 鼠标悬停在节点上，显示机场详细指标 (PageRank, 连接数)。
    *   **拖拽**: 可以拖动节点调整布局。
    *   **缩放**: 支持鼠标滚轮缩放查看细节。

## 6. 常见问题 (Troubleshooting)

*   **Q: 运行 visualization 时提示 "Data file not found"**
    *   A: 这意味着 Spark 任务没有成功生成 JSON 文件。请重新执行 **第二步**，并检查终端是否有报错。确保 `visualization/data/` 目录存在且有写入权限。

*   **Q: 图表显示为空白**
    *   A: 可能是浏览器无法加载 ECharts CDN。请检查网络连接，或者下载 `echarts.min.js` 到本地并修改 `network_viz.py` 中的引用路径。

*   **Q: 节点太少或太多**
    *   A: 可以在 `FlightNetworkAnalysis.scala` 中调整 `take(50)` 或 `take(200)` 的参数，重新编译并运行 Spark 任务来控制展示的规模。
