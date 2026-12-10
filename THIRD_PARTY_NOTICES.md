# 第三方软件与材料

## 课程数据与引用

- 课程 `runs.rar`、`logs.rar` 来自 GH-AWTrace，具体上游修订待核。数据集卡未列统一许可，工作流与日志沿用源仓条款。[数据集卡](https://huggingface.co/datasets/jaykay9999/GHAWTrace)
- 论文为 Jasem Khelifi、Hao Li、Ali Ouni、Mohammed Sayagh、Mohamed Aymen Saied（2026），*GH-AWTrace: A Large-Scale Dataset of GitHub Agentic Workflow Execution Logs*。报告与汇报注明出处及课程子集范围，复用图表、长引文标原始来源。[论文 v1](https://arxiv.org/abs/2611.06866v1)
- 教师 `GHAWTrace_ref/read_runs.py` 未标独立版本、作者或许可，衍生代码注明来源、限课堂范围。项目课件《大数据分析技术项目-2026版》未标独立许可，按原名与页码引用。[课件索引](technology_stack.md#课程资料与查阅路径)
- [课堂汇报总稿](submission/02-PPT/第6组-课堂汇报.pptx)的封面及 P01/P07/P08 正文沿用教师 `week9.1.kafka.pptx` 的 4:3 版式、校标和页脚，课件未另标模板许可。P08 页面截图来自本组课堂版。

## 直接依赖与运行工具

以下为实测版本。开发机锁定[基础三包](requirements.txt)、[演示三包](requirements-p08.txt)；Spark、PyArrow、DuckDB 读写 Parquet。

| 软件与用途 | 版本 | 来源与许可 |
|---|---|---|
| PyArrow · 投影、画像、产物读写 | 25.0.1；P03/P04 另验 16.1.0/22.0.0 | [Apache-2.0 及组件](https://github.com/apache/arrow/blob/main/LICENSE.txt) |
| NumPy · 特征、基准与模型矩阵 | 1.26.3；P04 另验 2.2.6 | [BSD-3-Clause](https://github.com/numpy/numpy/blob/main/LICENSE.txt) |
| scikit-learn · 聚类对照、Isolation Forest | 1.6.1 | [BSD-3-Clause](https://github.com/scikit-learn/scikit-learn/blob/main/COPYING) |
| DuckDB · SQL 查询与独立复算 | Python / CLI 2.0.1 | MIT（[绑定](https://github.com/duckdb/duckdb-python/blob/main/LICENSE) · [核心](https://github.com/duckdb/duckdb/blob/main/LICENSE)） |
| Streamlit、Plotly.py · 查询页与图表 | 1.68.0、7.2.0 | [Apache-2.0](https://github.com/streamlit/streamlit/blob/develop/LICENSE) · [MIT](https://github.com/plotly/plotly.py/blob/main/LICENSE.txt) |
| Spark / PySpark SQL、MLlib · 集群与本机复核 | 2.0.0 / 4.0.1；本机 Py4J 0.10.9.9 | [Apache-2.0](https://github.com/apache/spark/blob/master/LICENSE) · [NOTICE](https://github.com/apache/spark/blob/master/NOTICE) · [Py4J BSD-3-Clause](https://www.py4j.org/faq.html#what-is-the-license-of-py4j) |
| CPython · 开发与集群 | 本机 3.12.14，P03/P04/P05 回放另验 3.12.7/3.12.4/3.12.10；集群 2.7.5 | [PSF 及组件](https://docs.python.org/3/license.html) |
| SQLite · 覆盖对账；pandas · 教师示例、P08 表格 | SQLite 3.53.1；pandas 2.2.3、3.0.6 | [SQLite 公有领域](https://sqlite.org/copyright.html) · [pandas BSD-3-Clause](https://github.com/pandas-dev/pandas/blob/main/LICENSE) |
| Hadoop HDFS、JDK · 集群存储与 Spark 运行 | Hadoop 2.7.7；集群 Oracle JDK 1.8.0_471，本机 OpenJDK 21 | [Hadoop Apache-2.0](https://github.com/apache/hadoop/blob/trunk/LICENSE.txt)；JDK 见所用发行版 LICENSE |
| unar / lsar · RAR 解包、检查 | The Unarchiver CLI | [上游 LGPL v2.1](https://theunarchiver.com/command-line) · [Homebrew 标注 LGPL-2.1-or-later](https://formulae.brew.sh/formula/unar) |
| OpenSSH、Bash、Git · 集群编排与版本管理 | 本机 10.3p1、3.2.57、2.56.1 | [OpenSSH 分组件](https://github.com/openssh/openssh-portable/blob/master/LICENCE) · [macOS Bash GPLv2 或更新](https://github.com/apple-oss-distributions/bash/blob/main/bash-3.2/shell.c) · [Git GPLv2](https://github.com/git/git/blob/master/COPYING) |

报告用 TeX Live 2026、LuaLaTeX、ctex 2.6.5；中文版心、标题、署名、摘要与作者年份引文参照 [ICLR 2025 模板](https://github.com/ICLR/Master-Template/blob/master/iclr2025.zip)。PDF 嵌入 Fandol 0.3、macOS Times New Roman、Latin Modern 2.005 和 Computer Modern 字体子集。流程图、时间线为本组绘制，截图来自随包查询页。[ctex](https://ctan.org/pkg/ctex) · [Fandol](https://ctan.org/pkg/fandol) · [Latin Modern](https://ctan.org/pkg/lm) · [Computer Modern](https://ctan.org/pkg/cm)

## P08 传递依赖

验收环境为 macOS arm64、CPython 3.12.14；pandas 见上表，joblib 含 cloudpickle。P04 另验 SciPy 1.15.1，Windows 隔离测试用 tzdata 2026.6。[tzdata 许可](https://github.com/python/tzdata/blob/master/LICENSE)

| 发行包主许可 | 包与版本 |
|---|---|
| BSD-3-Clause | Altair 6.3.0、Click 8.5.1、cloudpickle 3.1.3、idna 3.20、itsdangerous 2.2.0、Jinja2 3.1.6、joblib 1.6.0、MarkupSafe 3.0.4、protobuf 7.36.2、python-dateutil 4.0.0、SciPy 1.16.3、Starlette 1.10.0、threadpoolctl 3.8.0、uvicorn 0.55.0、websockets 17.4 |
| MIT | AnyIO 4.16.0、attrs 26.1.0、charset-normalizer 3.5.3、h11 0.16.0、jsonschema 4.26.0、jsonschema-specifications 2025.9.1、narwhals 2.30.0、referencing 0.37.0、rpds-py 2026.9.1、urllib3 2.8.0 |
| Apache-2.0 | pydeck 0.9.3、python-multipart 0.0.34、Requests 2.34.2、tzdata 2026.6 |
| 其他 | packaging 26.4（Apache-2.0 OR BSD-2-Clause）、certifi 2026.11.20（MPL-2.0）、Pillow 13.0.0（MIT-CMU）、typing_extensions 4.16.0（PSF-2.0） |

[随包声明](submission/01-源码及使用说明/GH-AWTrace/THIRD_PARTY_NOTICES.md)列数据、论文及软件版本。P09 按实际分发内容保留版权、LICENSE、NOTICE，wheel 中本地库、前端组件及数据遵从各自条款。依赖变更记用途、来源、版本、环境和依赖层级；复用材料记作者、地址、修订、改动和许可。团队代码与文档授权另定。
