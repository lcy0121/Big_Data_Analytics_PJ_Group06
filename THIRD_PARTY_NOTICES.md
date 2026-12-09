# 第三方软件与材料

## 课程数据与引用

- 教师分发的 `runs.rar`、`logs.rar` 是 GH-AWTrace 运行表与日志子集，上游修订待核。数据集卡未列统一许可，工作流与日志沿用源仓条款。[数据集与引用](https://huggingface.co/datasets/jaykay9999/GHAWTrace)
- 项目报告引用 Jasem Khelifi、Hao Li、Ali Ouni、Mohammed Sayagh、Mohamed Aymen Saied（2026），*GH-AWTrace: A Large-Scale Dataset of GitHub Agentic Workflow Execution Logs*。制作汇报 PPT 时沿用此出处，说明课程子集的覆盖范围；复用论文图表或长段引文时注明原始来源。[论文 v1](https://arxiv.org/abs/2611.06866v1)
- 教师 `GHAWTrace_ref/read_runs.py` 未标独立版本、作者或许可，衍生代码注明来源、限课堂范围。`大数据分析技术项目-2026版.pptx` 未见独立许可；课件引用原名、页码。[课程索引](technology_stack.md#课程资料与查阅路径)
- 课堂汇报总稿及八份分项 PPT 的封面沿用教师课件 `week9.1.kafka.pptx` 的 4:3 版式、校标和页脚。P01、P07、P08 的正文也使用这套版式。课件未另标模板许可。P08 查询页截图取自本组提交版。[分项 PPT](submission/02-PPT/)

## 直接依赖与运行工具

开发机锁定[基础三包](requirements.txt)与[演示三包](requirements-p08.txt)。表中为交付时实测版本；Parquet 由 Spark、PyArrow、DuckDB 实现。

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

项目报告用 TeX Live 2026 的 LuaLaTeX 和 ctex 2.6.5 排版。版心尺寸、标题与作者位置、摘要缩进和作者年份引文参照 [ICLR 2025 官方模板](https://github.com/ICLR/Master-Template/blob/master/iclr2025.zip)，使用 ctex 实现中文样式。PDF 嵌入 Fandol 0.3 中文字体、macOS 提供的 Times New Roman 西文字体、Latin Modern 2.005 等宽字体及 Computer Modern 数学字体的子集。流程图和时间线由本组绘制，截图取自随包查询页。[ctex](https://ctan.org/pkg/ctex) · [Fandol](https://ctan.org/pkg/fandol) · [Latin Modern](https://ctan.org/pkg/lm) · [Computer Modern](https://ctan.org/pkg/cm)

## P08 传递依赖

macOS arm64、CPython 3.12.14 验收环境。pandas 见上表，joblib 内含 cloudpickle 实现。P04 复核另用 SciPy 1.15.1。Windows 隔离测试用 tzdata 2026.6。[tzdata 许可](https://github.com/python/tzdata/blob/master/LICENSE)

| 发行包主许可 | 包与版本 |
|---|---|
| BSD-3-Clause | Altair 6.3.0、Click 8.5.1、cloudpickle 3.1.3、idna 3.20、itsdangerous 2.2.0、Jinja2 3.1.6、joblib 1.6.0、MarkupSafe 3.0.4、protobuf 7.36.2、python-dateutil 4.0.0、SciPy 1.16.3、Starlette 1.10.0、threadpoolctl 3.8.0、uvicorn 0.55.0、websockets 17.4 |
| MIT | AnyIO 4.16.0、attrs 26.1.0、charset-normalizer 3.5.3、h11 0.16.0、jsonschema 4.26.0、jsonschema-specifications 2025.9.1、narwhals 2.30.0、referencing 0.37.0、rpds-py 2026.9.1、urllib3 2.8.0 |
| Apache-2.0 | pydeck 0.9.3、python-multipart 0.0.34、Requests 2.34.2、tzdata 2026.6 |
| 其他 | packaging 26.4（Apache-2.0 OR BSD-2-Clause）、certifi 2026.11.20（MPL-2.0）、Pillow 13.0.0（MIT-CMU）、typing_extensions 4.16.0（PSF-2.0） |

课堂版随附[数据来源与第三方软件](submission/01-源码及使用说明/GH-AWTrace/THIRD_PARTY_NOTICES.md)，列出数据、论文与实测软件版本。P09 按实际分发内容保留版权、LICENSE、NOTICE；wheel 内的本地库、前端组件和数据以随包条款为准。依赖变更记用途、来源、版本、环境及直接/传递关系；复用材料记作者、地址、修订、改动和许可。团队代码与文档授权另定。
