# 数据来源与第三方软件

## GH-AWTrace 数据与论文

本实验使用课程提供的 GH-AWTrace 子集。我们根据运行表中的创建时间和最后更新时间计算耗时，按触发事件和平台尝试次数等字段分析运行情况，再从执行日志中识别内部重试等事件。数据集主页介绍了数据来源和采集方法。工作流和日志的使用条款见各自的来源仓库。[GH-AWTrace 数据集](https://huggingface.co/datasets/jaykay9999/GHAWTrace)

Jasem Khelifi、Hao Li、Ali Ouni、Mohammed Sayagh、Mohamed Aymen Saied（2026），*GH-AWTrace: A Large-Scale Dataset of GitHub Agentic Workflow Execution Logs*。[论文](https://arxiv.org/abs/2611.06866v1)

## 运行环境

下表列出实验使用的软件和版本。按《使用说明》安装 `requirements-p08.txt` 中的依赖时，pip 也会读取 `requirements.txt`，一并安装抽取样本所需的包。完整许可条款见各发行包随附的许可文件。

| 软件 | 版本 | 在实验中的用途 | 许可 |
|---|---|---|---|
| CPython | 开发机 3.12.14，集群 2.7.5 | 运行分析与集群脚本 | PSF 及随附组件条款 |
| PyArrow、NumPy | 25.0.1、1.26.3 | Parquet 读写、数值计算 | Apache-2.0 及随附组件条款、BSD-3-Clause |
| scikit-learn | 1.6.1 | 聚类对照、Isolation Forest 排名 | BSD-3-Clause |
| DuckDB | 2.0.1 | 查询运行、画像与日志 | MIT |
| Streamlit、Plotly.py | 1.68.0、7.2.0 | 查询页、工作流活动图 | Apache-2.0、MIT |
| Spark / PySpark、Hadoop | 集群 2.0.0、Hadoop 2.7.7；开发机另用 PySpark 4.0.1、Py4J 0.10.9.9 | 分布式计算、HDFS 存储 | Spark、Hadoop 为 Apache-2.0；Py4J 为 BSD-3-Clause |
| SQLite、pandas | 3.53.1、3.0.6 | 日志覆盖统计、页面表格 | 公有领域、BSD-3-Clause |
| Java | 集群 Oracle JDK 8u471；本机 OpenJDK 21 | 启动 Spark 和本地集群测试 | 见所用 JDK 发行版的许可 |

## Python 环境的间接依赖

以下版本来自运行查询页面的 macOS arm64 环境。Windows 上的时区数据使用 tzdata 2026.6。

| 发行包主许可 | 包与版本 |
|---|---|
| BSD-3-Clause | Altair 6.3.0、Click 8.5.1、cloudpickle 3.1.3、idna 3.20、itsdangerous 2.2.0、Jinja2 3.1.6、joblib 1.6.0、MarkupSafe 3.0.4、protobuf 7.36.2、python-dateutil 4.0.0、SciPy 1.16.3、Starlette 1.10.0、threadpoolctl 3.8.0、uvicorn 0.55.0、websockets 17.4 |
| MIT | AnyIO 4.16.0、attrs 26.1.0、charset-normalizer 3.5.3、h11 0.16.0、jsonschema 4.26.0、jsonschema-specifications 2025.9.1、narwhals 2.30.0、referencing 0.37.0、rpds-py 2026.9.1、urllib3 2.8.0 |
| Apache-2.0 | pydeck 0.9.3、python-multipart 0.0.34、Requests 2.34.2、tzdata 2026.6 |
| 其他 | packaging 26.4（Apache-2.0 OR BSD-2-Clause）、certifi 2026.11.20（MPL-2.0）、Pillow 13.0.0（MIT-CMU）、typing_extensions 4.16.0（PSF-2.0） |
