# Flights Analysis System

离线 + 实时航班数据分析项目，包含 Spark 批处理、Kafka/Flume 流式采集以及 Web 可视化示例。

## 仓库结构

- `offline/`：离线作业的配置、SQL、Flume 模板等
- `streaming/`：实时链路相关配置，暂未验证
- `src/`：Spark / Scala 源码
- `docs/`：运维与部署文档
- `data/`：本地待上传的原始 CSV 数据

## 部署说明

完整的安装、配置与启动步骤都记录在 `docs/DEPLOYMENT_GUIDE.md`。  
请**严格**按照该文档的章节顺序执行。文档中也包含附录 A/B，可快速查看一键启停脚本与监控脚本。

## TODO
- [ ] 实时链路验证
- [ ] 多节点验证？
- [ ] 功能扩充
- [ ] ...

