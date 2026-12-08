# 技术栈与复跑手册

开发机用 Python 3.12 处理课程原件、复核 Parquet 并展示结果；课程集群用 Spark 2.0.0 和 HDFS 完成清洗、画像、聚类、运行评分。分析对象是已经归档的运行表与日志，整条链路按批次执行。[版本与许可](THIRD_PARTY_NOTICES.md)

<a id="local-checks"></a>

## 开发机准备

在仓库根目录激活 [README 的 Python 环境](README.md#p08-course-demo)。课程群提供 `GHAWTrace_ref/runs.rar`、`logs.rar`。若尚未解包，用 `unar` 解到新的数据目录。

```sh
P01_INPUT="$PWD/.local/ghawtrace"
mkdir -p "$P01_INPUT"
unar -q -D -o "$P01_INPUT" GHAWTrace_ref/runs.rar
unar -q -D -o "$P01_INPUT" GHAWTrace_ref/logs.rar
```

样本与演示无需本机 Spark。完整回归另需 JDK 21 和 PySpark 4.0.1。macOS 使用物理临时路径；执行器须能导入 `clean_runs.py`。

```sh
python -m pip install pyspark==4.0.1
export TMPDIR="$(cd "${TMPDIR:-/tmp}" && pwd -P)"
TZ=UTC SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="$PWD/ghawtrace/p02:$PWD" PYSPARK_PYTHON="$(command -v python)" \
  PYSPARK_SUBMIT_ARGS='--py-files ghawtrace/p02/clean_runs.py --conf spark.ui.enabled=false --conf spark.sql.ansi.enabled=false --conf spark.sql.shuffle.partitions=4 --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC pyspark-shell' \
  python -m unittest discover -s tests -v
```

<a id="submission-sync"></a>

## 更新课堂提交包

`submission/01-源码及使用说明/GH-AWTrace/` 是课堂版的打包来源。它的查询页默认展示随包四例，传入 `--config` 后可查完整批次。根目录的开发版查询页要求传入 `--config`。两个版本各有自己的使用场景和测试入口。[随包复现手册](submission/01-源码及使用说明/GH-AWTrace/实验复现.md)

在展开目录修改课堂版后，从仓库根目录执行以下命令。同步工具读取该目录中已跟踪及未被 Git 忽略的新增文件，更新同级 ZIP，并将内部使用说明复制到外层。`--check` 只核对归档成员、每个文件的内容和两份说明。

```sh
python3 tools/sync_submission.py
python3 tools/sync_submission.py --check
```

项目报告使用 TeX Live 2026 的 LuaLaTeX 和 `ctexart`，按 ICLR 2025 版式做中文排版，模板参数直接写在源稿中。实测西文使用 Times New Roman，未安装时采用 TeX 默认西文字体。将 [LaTeX 源稿目录](submission/03-项目文档/LaTeX/)复制到临时目录，在其中连续运行两次 `lualatex 项目报告.tex`。检查中文、图表、引用后，用生成的 PDF 更新 [03 里的成稿](submission/03-项目文档/项目报告.pdf)。两张矢量图直接写在源稿中，查询页截图与源稿同目录。

<a id="full-replay"></a>

## 从原件生成完整演示

1. **连课程网。** 在开发机执行 `ssh root@10.176.62.226 hostname`，按提示输入课程群口令，预期返回 `node1`。node1 运行 Spark Master 和 Driver，node2–4 为计算 Worker，node5 提供 `hdfs://10.176.62.230:9000`。集群实测 CentOS 7、Oracle JDK 8u471、Python 2.7.5、Hadoop 2.7.7。计算节点用 `/opt/spark` 下的 2.0.0；Driver 与 Executor 均用 UTC。[部署与启停命令](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/technology_stack.md#环境定版与复现)
2. **跑基础层。** 以下命令均在开发机执行。`P01_INPUT` 指向解包根；每轮使用该目录之外的新输出目录。脚本转码并向 node1 提交作业，导出结果后用 DuckDB 复核。阶段、错误日志和验收结果分别见 `replay.json`、各步 `.log` 和 `checked.json`。[编排实现](ghawtrace/p08/replay.py)
3. **生成查询配置并续跑。** 基础表、覆盖报告、Spark 原型必须来自同轮导出。续跑重读课程 TAR，构建日志指纹、联合排名和消融结果；末行打印的配置路径可直接替换 README 演示命令中的路径。[进阶实现](ghawtrace/p08/replay_advanced.py)

```bash
mkdir -p .local
BASE=$(mktemp -d "$PWD/.local/p08-base.XXXXXXXX")
python -m ghawtrace.p08.replay --source "$P01_INPUT" --output "$BASE" --node root@10.176.62.226
```

基础复跑成功后，留在同一终端。如果已取得成功的基础导出，也可把 `BASE` 指向该目录后从这里开始。

```bash
python -m ghawtrace.p08.configure --mode full \
  --p01 "$BASE"/p01/full-* --coverage-report "$BASE/coverage.json" \
  --p03 "$BASE"/p03/p03-* --p03-report "$BASE/p03-report.json" \
  --p04 "$BASE/clusters-full" --spark-prototypes "$BASE/p04-reports/p04_prototypes.json" \
  --scores "$BASE/scores" --lifecycle "$BASE"/lifecycle/p05-lifecycle-* --output "$BASE/query.json"
DEST="${BASE}-advanced"
python -m ghawtrace.p08.replay_advanced --base-config "$BASE/query.json" --input-root "$P01_INPUT" --output "$DEST" &&
  echo "$DEST/query.json"
```

## 按阶段复核

下表的命令链接固定在 P08 交付版本，包含该阶段的执行位置、变量、样本与全量示例。离线 Git 检出可用 `git show 737321c:README.md` 查看同一套命令。

| 阶段 | 代码与用途 | 复跑命令 |
|---|---|---|
| P01 输入 | [生成投影、归档索引及共用样本](ghawtrace/pipeline.py) | [小样本](README.md#开发者第一次运行) |
| P02 清洗 | [Spark 清洗](ghawtrace/p02/clean_runs.py)、[分区实验](ghawtrace/p02/partition_bench.py)、[核 TAR 覆盖](ghawtrace/p02/coverage.py) | [集群和覆盖](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#L56-L110) |
| P03 画像 | [四表生成](ghawtrace/feature_pipeline.py)、[多机画像对账](ghawtrace/p03/verify_cluster.py) | [生成、HDFS 取表与复验](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#L112-L163) |
| P04 聚类 | [JVM MLlib](ghawtrace/p04/spark_cluster.py)、[开发机对照](ghawtrace/p04/verify_clusters.py) | [双引擎与原型](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p04-clustering) |
| P05 异常 | [运行评分](ghawtrace/p05/score_runs.py)、[生命周期](ghawtrace/p05/lifecycle_pipeline.py)、[时间回测](ghawtrace/p05/backtest.py) | [评分](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p05-run-scores) · [区间与回放](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p05-replay) |
| P06 日志 | [解析](ghawtrace/p06/parse_logs.py)、[样本指纹](ghawtrace/p06/fingerprint.py)、[全量归并](ghawtrace/p06/full_pipeline.py) | [样本与全量](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#L341-L382) |
| P07 排名 | [固定样本、训练与消融](ghawtrace/p07/pipeline.py)、[证据复核](ghawtrace/p07/evidence_audit.py) | [模型与盲包](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p07-review) · [重建署名回执](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p07-ai-review) |
| P08 查询 | [同批校验](ghawtrace/p08/configure.py)、[DuckDB 查询](ghawtrace/p08/query.py)、[Streamlit 页面](ghawtrace/p08/app.py) | [基础双跑对账](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p08-replay) · [样本与排名联查](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/README.md#p08-advanced) |

**验收演示和 SQL。** `REF` 指向固定课程参考配置，`DEST` 指向上述进阶输出。五项 SQL 专用于**首轮验收导出**，`FIRST` 须包含与入库回执一致的 `checked.json`；`P01_INPUT/runs` 提供原片。演示检查覆盖四例、六张表、页面证据及混批拒绝。

```sh
REF=.local/p08/course-query/query.json
FIRST=.local/p08/basic
python -m tests.check_p08_course_demo --reference "$REF" --replay "$DEST/query.json" --output "$DEST/demo-check.json"
python -m tests.check_p08_duckdb_case --base-run "$FIRST" --raw-runs "$P01_INPUT/runs" > "$DEST/duckdb-case.json"
cmp "$DEST/duckdb-case.json" reports/p08/p08_t03_crosscheck.json
```

## 表的粒度与分析口径

工作流键为 `(repo_id, workflow_path)`，路径区分大小写。run 和仓库 ID 为 64 位整数，attempt 从 1 起。时间统一 UTC，周从周一开始。跨表连接先核固定批次、摘要和键，展开 attempt/证据后按唯一 run 还原分母。[字段定义](ghawtrace/features.py)

| 产物 | 每行代表什么 | 使用时注意 |
|---|---|---|
| `runs_input`、`runs_clean` | 一个 `run_id` | 原片 19 列。P01 取 13 列写成本地 `runs_input.parquet`（实测 Parquet 2.6/Snappy）。集群复跑时，开发机从原片取相同的 13 列，转为 Parquet 1.0/Snappy，再上传给 Spark 2 清洗。创建时间无效的记录隔离，未完成 run 仍计活动。 |
| `workflow_profile`、`workflow_event_mix` | 一个工作流；一个工作流的一种事件 | 跳过率除以全部 run，失败率除以 success + failure，重试率以已完成且尝试数有效的 run 为分母。零分母记空。 |
| `workflow_week`、`workflow_asof` | 工作流 × UTC 周；工作流 × 截点 | 区分完整周零活动、出现前、部分周与未知。截点只使用此前可见信息。Spark 2 用[项目读取器](ghawtrace/p03/read_features.py)恢复 UTC 微秒字段。 |
| `workflow_clusters`、`run_scores` | 一个工作流；一次运行 | 仅一次运行归入原型 −1。每个 run 保留评分状态、支持数和原因，未评分也保留行。 |
| `lifecycle_intervals` | 工作流 × 区间类型 × 起始周 | 同列报警周、延迟和截尾。只有 `detected` 计报警；低支持另列。 |
| `attempt_index`、`attempt_fingerprint`、`run_fingerprint` | 前两张按 run × attempt，后者按 run | 须核同仓。源表登记、课程包非空 ZIP、可用日志、指纹命中各自计数。 |
| `log_evidence` | run × attempt × 成员 × 原行号 | 只展示脱敏摘录。一次平台重跑与日志内重试分开统计。 |
| `candidates`、`rankings`、`ablations` | 归档候选 run；合格 run；评估 run × 移除的特征组 | 名次只在同一时间段、相同行集比较。模拟指纹标 `source_kind=fixture`。 |

### 模型与时间边界

- **聚类。** 对十项特征进行对数或原值变换，在多运行工作流上以中位数填补、样本标准差归一化。Spark 与 scikit-learn 比 K=4–8、种子 42/102/202，按轮廓、规模、稳定性与代表样本选择 K=6。[特征与参数](ghawtrace/p04/spec.py) · [选型实测](reports/p04/p04_k_selection.json)
- **运行评分。** 按最终更新时间取同工作流此前至多 64 个合格 run；同刻完成共享此前历史。每项至少 5 个参照。耗时与历史中位数的绝对差 `d` 对应的分数为 `d / (d + max(1 秒, 1.4826 × MAD))`。重试项用历史尾频，两项取可用最大值，记录 `scored/partial/unscored` 及原因。[评分实现](ghawtrace/p05/score_runs.py)
- **生命周期。** 用连续周的运行数检测沉寂、恢复、突发；未知周打断连续性，部分周有活动可结束沉寂。按 33/13/12 周划分基线、调参、评估，评估前冻结阈值。[参数与限制](reports/p05/p05_t03_parameter_evidence.json)
- **日志指纹。** 按索引读取归档，优先整份 Agent job 日志，否则取目标步骤。每百行频率的分母是所选日志的所有非空行。代码围栏及其中的引用也计入行数，只在匹配指纹时跳过。按 run 合并解析成功的 attempt 后，有行无命中记 0，没有非空行时计数和频率均记空。指纹可见时刻取 run 更新时间与日志最晚时间的较晚者，缺更新时间时取日志时间。联合评分只用评分时已可见的指纹。[日志选取](ghawtrace/p06/parse_logs.py) · [匹配规则](ghawtrace/p06/fingerprint.py) · [按 run 归并](ghawtrace/p06/full_pipeline.py)
- **联合排名。** 2026-08-01 前训练、8 月验证、9 月起评估，以 P05 评分时点切分。仅训练段拟合预处理；两套 Isolation Forest 共用行集及种子 42，各 128 棵树。逐组去掉指纹并重训以解释排名变化。[选样](ghawtrace/p07/cohort.py) · [训练](ghawtrace/p07/model.py)

## 课程资料与查阅路径

《大数据分析技术项目-2026版》第 4 页列选题 5，第 5 页要求在集群搭建实验环境，每组用 20–30 分钟汇报和演示。第 6 页列两项课堂环节（PPT 讲解、Demo 演示）和三项提交材料（源代码/使用说明、PPT、项目文档）。

周课件共 22 份、826 页，以下页码从 1 起。

| 项目用法 | 课件与页码 |
|---|---|
| 批处理、考核 | `week1.1.大数据分析技术.pptx` 32、36 |
| 列投影与转码 | `week7.3.parquet.pptx` 2–8、12–15 |
| 集群、共享存储 | `week1.2.Hadoop概述.pptx` 11–17；`week2.1.HDFS.pptx` 19–25、43、45–50、52–54；`week6.1.spark-general.pptx` 27–31 |
| 分区与 Shuffle | `week2.2.Mapreduce.pptx` 16、20–29、44；`week6.2.spark原理.pptx` 14–21、26–27 |
| K-means 与原型 | `week3.2.Kmeans.pptx` 3–8；`week4.1.机器学习.pptx` 51–57；`week4.2.聚类.pptx` 4–10 |
| 时间窗 | `week5.1_stream.pptx` 16、18–21 |
| 交互查询 | `week7.1.交互式查询.pptx` 2–6、9–10；`week7.2.Dremel.pptx` 23、25、27 |
| 拓展阅读 | `week3.1.tfidf.pptx` 2–7（备选文本方法）；`week9.1.kafka.pptx` 11–17、`现代大数据系统技术生态.pptx` 69–71、74（消息传递与批流系统） |

[交付时的逐字段契约、硬件巡检与历史环境](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/technology_stack.md)
