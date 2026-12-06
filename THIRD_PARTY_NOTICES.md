# 第三方软件与材料声明

直接锁定见[基础三包](requirements.txt)、[P08 三包](requirements-p08.txt)。完整许可随包。

## 数据集、论文与课程材料

教师分发 `runs.rar`、`logs.rar`（运行表、日志子集），上游修订待核。工作流与日志沿用源仓条款，数据集卡无统一许可。 [数据集与引用](https://huggingface.co/datasets/jaykay9999/GHAWTrace)

文档、报告、PPT 按原顺序引 Jasem Khelifi、Hao Li、Ali Ouni、Mohammed Sayagh、Mohamed Aymen Saied，*GH-AWTrace: A Large-Scale Dataset of GitHub Agentic Workflow Execution Logs*（2026，arXiv:2611.06866v1）。交代采集方法、限制，复用图表或长段另核来源。[论文 v1](https://arxiv.org/abs/2611.06866v1)

教师 `GHAWTrace_ref/read_runs.py` 示范抽样与字段，无独立版本、作者或许可声明；衍生代码注明来源、限课堂范围。项目课件 `大数据分析技术项目-2026版.pptx` 未见独立许可。引用课程 PPT/PPTX 标原名、页码。 [索引](technology_stack.md#课程资料与查阅路径)

## 分析、实验与演示

| 软件 | 用途与实测版本 | 许可 |
|---|---|---|
| Spark / PySpark（SQL、MLlib） | 集群 2.0.0 清洗、画像、评分、P04 JVM 聚类。本机 4.0.1 逐键复核 P05-T01，含 [Py4J 0.10.9.9（BSD-3-Clause）](https://www.py4j.org/faq.html#what-is-the-license-of-py4j) | Apache-2.0 及组件。[LICENSE](https://github.com/apache/spark/blob/master/LICENSE) · [NOTICE](https://github.com/apache/spark/blob/master/NOTICE) |
| Apache Arrow / pyarrow | 25.0.1。教师示例、P01–P04 Parquet、P05 复算回放、P06 指纹与证据、P07 分批核证、P08 读表；P03/P04 另验 16.1.0/22.0.0 | [Apache-2.0 及组件](https://github.com/apache/arrow/blob/main/LICENSE.txt) |
| NumPy | 1.26.3 与 Arrow 25.0.1 联测。P03 分组、分位数和周面板，P04 本机标准化（另验 2.2.6），P05 合成基准与参数实验，P07 训练矩阵与缺失值。集群画像与聚类无需 NumPy | [BSD-3-Clause](https://github.com/numpy/numpy/blob/main/LICENSE.txt) |
| SQLite / sqlite3 | 3.53.1，P02-T04 磁盘对账 run/attempt | [核心公有领域](https://sqlite.org/copyright.html) |
| pandas | 教师示例 2.2.3，P08 表格由 Streamlit 引入 3.0.6 | [BSD-3-Clause](https://github.com/pandas-dev/pandas/blob/main/LICENSE) |
| DuckDB Python / CLI | 2.0.1。教师 SQL 示例、P08 查本地 Parquet 与独立复算 | [Python 绑定 MIT](https://github.com/duckdb/duckdb-python/blob/main/LICENSE) · [核心 MIT](https://github.com/duckdb/duckdb/blob/main/LICENSE) |
| scikit-learn | 1.6.1。P04 对照聚类、轮廓系数、跨种子/引擎 ARI；复核环境 SciPy 1.15.1、joblib 1.6.0、threadpoolctl 3.8.0 均为 BSD-3-Clause。P07 Isolation Forest 用于课程基线、正式双模型及模拟消融 | [BSD-3-Clause](https://github.com/scikit-learn/scikit-learn/blob/main/COPYING) |
| Streamlit / Plotly.py | 1.68.0 / 7.2.0。P08 展示工作流原型、run、周区间时间线、归档索引、脱敏行和模型排名 | [Streamlit Apache-2.0](https://github.com/streamlit/streamlit/blob/develop/LICENSE) · [Plotly.py MIT](https://github.com/plotly/plotly.py/blob/main/LICENSE.txt) |

**P08 传递依赖**（macOS arm64 / CPython 3.12.14）。Plotly.py 依赖 narwhals、packaging；Streamlit 引入表格、图表、HTTP 组件；scikit-learn 用 SciPy 1.16.3；joblib 内含 cloudpickle 实现。包元数据用 `python -c "from importlib.metadata import metadata; print(metadata('streamlit'))"` 查。

| 发行包许可 | P08 环境中的传递依赖（上表另列 pandas） |
|---|---|
| BSD-3-Clause | Altair 6.3.0、Click 8.5.1、cloudpickle 3.1.3、idna 3.20、itsdangerous 2.2.0、Jinja2 3.1.6、joblib 1.6.0、MarkupSafe 3.0.4、protobuf 7.36.2、python-dateutil 4.0.0、SciPy 1.16.3、Starlette 1.10.0、threadpoolctl 3.8.0、uvicorn 0.55.0、websockets 17.4 |
| MIT | AnyIO 4.16.0、attrs 26.1.0、charset-normalizer 3.5.3、h11 0.16.0、jsonschema 4.26.0、jsonschema-specifications 2025.9.1、narwhals 2.30.0、referencing 0.37.0、rpds-py 2026.9.1、urllib3 2.8.0 |
| Apache-2.0 | pydeck 0.9.3、python-multipart 0.0.34、Requests 2.34.2、tzdata 2026.6 |
| 其他 | packaging 26.4 为 Apache-2.0 OR BSD-2-Clause，certifi 2026.11.20 为 MPL-2.0，Pillow 13.0.0 为 MIT-CMU，typing_extensions 4.16.0 为 PSF-2.0 |

表列 Python 包主许可；wheel 内本地库、浏览器组件及数据见随包许可。[Streamlit](https://pypi.org/project/streamlit/) · [Plotly.py](https://pypi.org/project/plotly/) · [scikit-learn](https://pypi.org/project/scikit-learn/)

## 运行与开发环境

| 软件 | 用途与实测版本 | 许可 |
|---|---|---|
| CPython、标准库 | 本机 3.12.14，P03 3.12.7，P04 3.12.4，P05-T02/T03 3.12.10，集群 2.7.5。使用 tarfile、zipfile、io、re | [PSF 及历史/组件许可](https://docs.python.org/3/license.html) |
| tzdata | Windows 隔离测试环境用 2026.6 补时区数据 | [Python 包 Apache-2.0](https://github.com/python/tzdata/blob/master/LICENSE) |
| The Unarchiver CLI | 本机 unar、lsar 解包或检查 RAR | 随包 LGPL v2.1，Homebrew 标 LGPL-2.1-or-later。[上游](https://theunarchiver.com/command-line) · [配方](https://formulae.brew.sh/formula/unar) |
| JVM / JDK | 集群 Spark 用 Oracle JDK 1.8.0_471，本机 P05-T01 用 OpenJDK 21 | 各发行版 LICENSE 与第三方声明 |
| Apache Hadoop | HDFS 跨节点存储，`hadoop version` 实测 2.7.7 | [Apache-2.0 及组件](https://github.com/apache/hadoop/blob/trunk/LICENSE.txt) |
| OpenSSH / Bash | P08 使用系统 ssh、scp 与集群 Bash，本机 OpenSSH 10.3p1、Bash 3.2.57 | [OpenSSH 分组件许可](https://github.com/openssh/openssh-portable/blob/master/LICENCE) · [macOS Bash 3.2：GPLv2 或更新版](https://github.com/apple-oss-distributions/bash/blob/main/bash-3.2/shell.c) |
| Git | 版本管理，2.56.1 | [GPL v2](https://github.com/git/git/blob/master/COPYING) |

Parquet 按 Spark、PyArrow、DuckDB 实现列示。团队特征、模型及文档授权另定。

## 锁定、更新与提交

依赖变更记用途、版本、来源、实测环境与直接/传递关系；复用材料记作者、地址、修订、改动、许可。P09 核提交包与环境，保留版权、LICENSE、NOTICE、工具来源，在[历史](history.md)记日期、版本。分类参考[刘陈昱的第三方声明](https://github.com/lcy0121/dsh-plugin-compat-check/blob/main/THIRD_PARTY_NOTICES.md)。
