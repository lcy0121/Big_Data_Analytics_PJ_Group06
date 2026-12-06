# Agent 运行行为画像与异常发现

大数据分析技术期末项目 · 第 6 组 · 选题 5

在课程集群分析 GitHub Agent 工作流的画像、异常和节律，从工作流、run 追至日志行，查找结构化指标遗漏的案例。

## 当前可用内容

截至 2026-12-06，P00–P08 已验收。P01 共用样本；P02 五节点、清洗、分区与覆盖；P03 三 Worker 双跑 11,396 × 106 画像，四表上 HDFS，覆盖 59 个 UTC 周；P04 六簇及单次运行组；P05 集群评分与本机 Spark 4 逐键一致，生命周期与回放已在开发机全量复现。 [P04](#p04-clustering) · [P05 评分](#p05-run-scores) · [回放](#p05-replay)

P06 在 30,393 个归档 run 中产出 49,476 行脱敏证据。P07 对 15,605 个共同样本重训双模型，评估段 Top-20 重合 6 个。刘陈昱署名证据复核报告，Codex 对 24 例的判读均为证据不足。[P06](#p06-full) · [P07](#p07-ai-review)

P08 从教师原件验过两轮基础链、同批日志与四例演示。黄志成独立复核，刘陈昱侧复现其五项 SQL。下一阶段 P09 打包、报告、演练。 [正式演示与交叉复核](#p08-course-demo)

Git 保存代码、文档，课程群或组内另存原件、批次。

| 材料 | 内容 |
|---|---|
| `大数据分析技术项目-2026版.pptx` | 第 4 页选题，第 5–6 页集群、汇报与提交要求 |
| `GHAWTrace_ref/runs.rar` | 165 片 Parquet 2.6（19 列，ZSTD），4,112,526 个唯一 run，2,969 个仓库、11,396 个有记录的工作流 |
| `GHAWTrace_ref/logs.rar` | 92 个仓库 TAR、30,427 个非空 attempt ZIP，对应 30,393 个 run、475 个工作流，均能关联运行表 |
| `GHAWTrace_ref/2611.06866v1.pdf` | 采集、日志留存与案例；核验的 25,014 个工作流中 13,618 个未观测到运行 |
| `GHAWTrace_ref/read_runs.py` | 教师整表、逐片、DuckDB SQL 示例，默认 Windows 路径 |

## 开发者第一次运行

可取共享批次，或用 Python 3.12（实测 3.12.14）和 `unar` 自建。已解包则将 `P01_INPUT` 设为 `runs/*.parquet` 与 `logs/*.tar` 的共同父目录。macOS 测试直接调用解析器时需物理临时路径，先执行 `export TMPDIR="$(cd "${TMPDIR:-/tmp}" && pwd -P)"`。

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt

P01_INPUT=${P01_INPUT:-"$PWD/.local/ghawtrace"}
mkdir -p "$P01_INPUT"
# 已解包时跳过下面两条 unar 命令。
unar -q -D -o "$P01_INPUT" GHAWTrace_ref/runs.rar
unar -q -D -o "$P01_INPUT" GHAWTrace_ref/logs.rar

mkdir -p .local
python -m ghawtrace.pipeline --input-root "$P01_INPUT" --output-root .local/p01 --mode sample > .local/p01-result.json
BATCH=$(python -c 'import json; print(json.load(open(".local/p01-result.json"))["batch_dir"])')
python -m unittest discover -s tests -v
```

- `sample/full` 扫描原片和 TAR，返回 `batch_dir/reused`。批次含 `manifest.json`、运行投影 `runs_input.parquet`、记录 ZIP 的 `tar_path/tar_member` 的 `attempt_index.parquet`。
- 样本 747 个 run、294 个 attempt。`sample_manifest.json` 列 run ID、六类锚点及 12 个完整工作流（cohort）。按周或工作流统计用完整 cohort，测试含合成边界例。[批次约定](technology_stack.md#表的粒度与分析口径)
- 缺 PySpark 跳过 4 项，缺 P08 查询依赖时跳过相应测试。完整回归需 JDK 21、`python -m pip install -r requirements-p08.txt pyspark==4.0.1` 和以下配置。

```sh
TZ=UTC SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="$PWD/ghawtrace/p02:$PWD" PYSPARK_PYTHON="$(command -v python)" \
  PYSPARK_SUBMIT_ARGS='--py-files ghawtrace/p02/clean_runs.py --conf spark.ui.enabled=false --conf spark.sql.ansi.enabled=false --conf spark.sql.shuffle.partitions=4 --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC pyspark-shell' \
  python -m unittest discover -s tests -v
```

### 登录课程集群

课程网内 `ssh root@10.176.62.226`，输入课程群口令，`hostname` 应为 `node1`。IP 见腾讯文档第 6 组行；失败向教师报节点、错误。[节点分工](technology_stack.md#环境定版与复现)

### P02 集群清洗与分区实验

HDFS 已有全量输入。开发机自转码用 `python ghawtrace/p02/convert_for_spark2.py "$P01_INPUT/runs" .local/runs_snappy`（Python 3、13 列、Parquet 1.0/Snappy）。输入输出目录须互不包含。可追加正整数限制片数，`--clean-output` 清空旧输出。

node1 仓库根目录用 Bash 新建输出，36 个 Shuffle 分区清洗，同批对照 24/200 分区。

```bash
NN=hdfs://10.176.62.230:9000
DATA="$NN/data/ghawtrace"
WORK=$(mktemp -d)
OUT="$DATA/p02_$(basename "$WORK")"
P02=ghawtrace/p02
submit() {
  /opt/spark/bin/spark-submit --master spark://10.176.62.226:7077 --deploy-mode client \
    --executor-cores 2 --executor-memory 1536m --conf "spark.hadoop.fs.defaultFS=$NN" \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC "$@"
}
submit --conf spark.sql.shuffle.partitions=36 "$P02/clean_runs.py" \
  "$DATA/runs_snappy" "$OUT/clean" "$WORK/clean.json"
TOKEN=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["batch_token"])' "$WORK/clean.json")
for n in 24 200; do
  submit --conf "spark.sql.shuffle.partitions=$n" "$P02/partition_bench.py" \
    "partition-p$n" "$OUT/clean/batches/$TOKEN/runs_clean" "$OUT/p$n" "$WORK/p$n.json"
done
```

冒烟作业按组计数求和，输入无表头 TSV（组键、整数）。三个合成边界脚本应均输出 `ALL PASS`。

```bash
printf 'alpha\t1\nalpha\t2\nbeta\t3\nbeta\t5\ngamma\t4\n' | hdfs dfs -put - "$OUT/sample.tsv"
submit "$P02/p02_t02_smoke.py" "$OUT/sample.tsv" "$OUT/smoke"
for test in verify_nullable_fields inject_failure verify_time_precision; do
  /opt/spark/bin/spark-submit --master 'local[1]' --py-files "$P02/clean_runs.py" \
    --conf spark.pyspark.python=python --conf spark.pyspark.driver.python=python \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC "$P02/$test.py"
done
```

[边界案例与批次差异](history.md#p02-revisions) · [集群启停](technology_stack.md#环境定版与复现)

### P02 日志覆盖审计

开发机 Python 3，样本/全量沿用 P01 的 `BATCH`、`P01_INPUT`。

```sh
python -m ghawtrace.p02.coverage --batch "$BATCH" --tar-dir "$P01_INPUT/logs" --output .local/coverage.json
```

按 TAR 核 ZIP、唯一 run、工作流数，按 UTC 创建月 × 原始 event 报分子、分母。多 attempt 折为一个 run，供 P06 对账。[全量报告](reports/p02/p02_t04_coverage.json)

### P03 工作流画像与周特征

输入支持 P01 批次（优先读 `runs_input.parquet`）、P02 `runs_clean`、单个 Parquet 或 Hive 嵌套分区。[必需列](technology_stack.md#表的粒度与分析口径)

```sh
python -m ghawtrace.feature_pipeline --runs-input "$BATCH" --output-root .local/p03
```

画像、事件、周面板、截点四表共用 manifest，记输入摘要和 11 项对账。同输入可复用。样本约 1–3 秒，全量约 1–2 分钟。自动发现样本清单或用 `--sample-manifest` 指定。完整 cohort 可判零运行周，其余未观测周为 `unknown`。`--cutoffs` 指定截点表，`--cutoff-grid none` 关闭默认网格并保留空表结构。[字段](technology_stack.md#表的粒度与分析口径) · [手算例](tests/test_p03.py)

### 组员取用已验收的全量表

P04 用 `workflow_profile`，P05 用周表与截点，P07 用截点，事件明细在 `workflow_event_mix`。四表共用成功 manifest。共享根目录另存 P06 所需的 P02-T04 覆盖报告。node1 用 Spark 2 核行数与 UTC 范围。

```sh
HDFS=hdfs://10.176.62.230:9000/data/ghawtrace
SHARED="$HDFS/group06_accept_xrxGyscu"
FEATURES="$SHARED/p03-76f186f28bf8fb2208a4b1af2faab4df8011073df778eab7bd3f995dee9063b2"
/opt/spark/bin/spark-submit --master 'local[1]' --py-files ghawtrace/p02/clean_runs.py \
  --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
  --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
  ghawtrace/p03/read_features.py "$FEATURES"
```

下游沿用 UTC 配置及 `--py-files ghawtrace/p03/read_features.py,ghawtrace/p02/clean_runs.py`，以 `from read_features import read_features`、`df = read_features(spark, batch_uri, "workflow_profile")` 读取；下载后可用 Python 3 / PyArrow 直接读。

### 复跑 P03-T02 集群验收

node1 沿用 P02 的 `submit`、`DATA`。Worker 按工作流聚合，gzip JSON 行含分区、节点及应用 ID。

```sh
CLEAN_BATCH="$DATA/p02_t03_run1/batches/app-20261125190005-0027_8644c332"
WORK=$(mktemp -d)
SPARK_OUT="$DATA/p03_$(basename "$WORK")"
submit --conf spark.cores.max=12 --conf spark.sql.shuffle.partitions=24 \
  ghawtrace/p03/spark_profile.py "$CLEAN_BATCH" "$SPARK_OUT"
CLEAN="$WORK/${CLEAN_BATCH##*/}"
hdfs dfs -get "$CLEAN_BATCH" "$CLEAN"
hdfs dfs -get "$SPARK_OUT" "$WORK/spark-out"
(cd "$CLEAN/runs_clean" && sha256sum *.parquet) > "$WORK/clean.sha256"
echo "$WORK"
```

复制整个 `WORK` 到 Python 3 开发机并重设路径。仓库根目录重建四表，核输入摘要、多机证据、画像键值及空值，预期 `mismatches: 0`。

```sh
CLEAN="$WORK/app-20261125190005-0027_8644c332"
python -m ghawtrace.feature_pipeline --runs-input "$CLEAN/runs_clean" --output-root "$WORK/reference"
python -m ghawtrace.p03.verify_cluster --reference "$WORK"/reference/p03-* \
  --spark-output "$WORK/spark-out" --p02-marker "$CLEAN/_SUCCESS" \
  --clean-sha256 "$WORK/clean.sha256" --report "$WORK/acceptance.json"
```

<a name="p04-clustering"></a>

### P04 无监督聚类与行为原型

开发机 Python 3 安装 `requirements.txt`（含 `scikit-learn==1.6.1`）。令 `P03_LOCAL` 指向验收的 11,396 × 106 画像批次或 `workflow_profile.parquet`。保留全量输出路径供跨引擎复核。

```bash
P03_ID=$(python -c 'import json; print(json.load(open("reports/p03/p03_t02_acceptance.json"))["p03_batch"])')
P03_LOCAL=${P03_LOCAL:-.local/p03/$P03_ID}
P04_OUT=${P04_OUT:-.local/p04}
SKLEARN_LOCAL=$(python -m ghawtrace.p04.cluster_pipeline --profile-input "$P03_LOCAL" --output-root "$P04_OUT" --mode full |
  python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
```

样本冒烟从 P01 样本 `BATCH` 生成画像并聚类，跨引擎对照使用全量。

```bash
P03_SAMPLE=$(python -m ghawtrace.feature_pipeline --runs-input "$BATCH" --output-root .local/p03-sample |
  python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
P04_SAMPLE=$(python -m ghawtrace.p04.cluster_pipeline --profile-input "$P03_SAMPLE" --output-root "$P04_OUT" --mode sample |
  python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
```

聚类批次含 `workflow_clusters.parquet`、`k_selection.json`、`prototypes.json`、`manifest.json`。单次组 1,186（`isolated_single_run`，簇 −1），多运行组 10,210（10 维聚类）。 [口径与特征](technology_stack.md#p04-clustering)

**组内取表。** node1 用 PySpark 2 读取 HDFS 正式批次。

```python
batch = "hdfs://10.176.62.230:9000/data/ghawtrace/group06-p04-20261128/full/p04-app-20261128094503-0046-04d83a2a84d4"
clusters = spark.read.parquet(batch + "/workflow_clusters")
print(clusters.count(), clusters.select("repo_id", "workflow_path").distinct().count())  # 均为 11396
```

**集群复跑。** node1 打包源码，关闭本地性等待。主跑 24 分区、K=4–8 × 三种子，复跑 17 分区、K=6、种子 42；分别导出验收。P08 集群编排含两步。 [打包及两轮 spark-submit](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/cf544ac88a3c42bb375722a6c1af302ec01c9dae/README.md#L197-L218) · [集群编排](ghawtrace/p08/cluster.sh)

**开发机验收。** node1 用 `hdfs dfs -get` 取两轮 `P04_SUCCESS`，下载到开发机，令 `FULL_LOCAL`、`REPEAT_LOCAL` 各指向含清单的批次。下例按课程网回执取表。

```bash
NODE=root@10.176.62.226
P04_RECEIPT=reports/p04/p04_cluster_acceptance.json
FULL_URI=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["output_uri"])' "$P04_RECEIPT")
REPEAT_URI=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["repeat_run"]["output_uri"])' "$P04_RECEIPT")
REMOTE_DIR=$(ssh "$NODE" mktemp -d)
P04_INPUTS=$(mktemp -d "$P04_OUT/inputs.XXXXXXXX")
ssh "$NODE" hdfs dfs -get "$FULL_URI" "$REPEAT_URI" "$REMOTE_DIR" &&
  scp -r "$NODE:$REMOTE_DIR/${FULL_URI##*/}" "$NODE:$REMOTE_DIR/${REPEAT_URI##*/}" "$P04_INPUTS/"
FULL_LOCAL="$P04_INPUTS/${FULL_URI##*/}"
REPEAT_LOCAL="$P04_INPUTS/${REPEAT_URI##*/}"
```

用全量画像、两轮 Spark 和本机全量聚类核键集、标准化精度、网格、Worker 行数及跨引擎结果，报告写入本机。[集群验收](reports/p04/p04_cluster_acceptance.json) · [K 选型](reports/p04/p04_k_selection.json) · [原型与边界](reports/p04/p04_prototypes.json) · [HDFS 读回](reports/p04/p04_hdfs_readback.json)

```bash
python -m ghawtrace.p04.verify_clusters --profile-input "$P03_LOCAL" \
  --spark-batch "$FULL_LOCAL" --repeat-batch "$REPEAT_LOCAL" \
  --local-batch "$SKLEARN_LOCAL" --report-dir "$P04_OUT/verification"
```

<a name="p05-run-scores"></a>

### P05-T01 单次运行评分

T01 核 P02 不可变批次的 JSON `_SUCCESS` 及 `runs_clean/` 逐片 SHA-256。样本筛目标，同工作流历史仍用全量。开发机 Bash 沿用完整回归环境、P03 的 `WORK` 和 P01 样本 `BATCH`；也可另取 `CLEAN_BATCH`，指定 `CLEAN`、`SAMPLE`。

```bash
CLEAN="$WORK/app-20261125190005-0027_8644c332"
SAMPLE="$BATCH/sample_manifest.json"

OUT=$(mktemp -d "$PWD/.local/p05-rerun.XXXXXXXX")
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$(command -v python)"
score_runs() {
  spark-submit --master 'local[4]' --driver-memory 3g \
    --conf spark.sql.shuffle.partitions=24 \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=UTC \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=UTC \
    ghawtrace/p05/score_runs.py "$CLEAN" "$@"
}
score_runs "$OUT/sample" --sample-manifest "$SAMPLE"
score_runs "$OUT/full"
score_runs "$OUT/repeat" --partitions 17
python -m ghawtrace.p05.verify_scores --clean-batch "$CLEAN" --sample-manifest "$SAMPLE" \
  --sample-batch "$OUT"/sample/p05-* --full-batch "$OUT"/full/p05-* \
  --repeat-batch "$OUT"/repeat/p05-* > "$OUT/acceptance.json"
```

P07/P08 取作业返回的成功批次，按 `run_id` 连接。全量/样本各 4,112,526/747 个唯一 run，业务列逐键核对，按清洗记录独立复算样本与具名案例。 [评分口径](technology_stack.md#p05-scoring) · [本机报告](reports/p05/p05_t01_acceptance.json)

**组内取表。** node1 用 PySpark 读正式全量。

```python
batch = "hdfs://10.176.62.230:9000/data/ghawtrace/group06-p05-FIx6sUOQ/full/p05-app-20261127011053-0038-9a9bf37e4593"
scores = spark.read.parquet(batch + "/run_scores")
print(scores.count(), scores.select("run_id").distinct().count())  # 均为 4112526
```

**集群复跑。** node1 沿用 `submit`、`DATA`、`CLEAN_BATCH`，`SAMPLE` 指向本节点 P01 样本清单。三次各返回 HDFS 批次地址。

```bash
WORK=$(mktemp -d)
OUT="$DATA/p05_$(basename "$WORK")"
score() {
  submit --conf spark.cores.max=12 --conf spark.sql.shuffle.partitions=24 \
    ghawtrace/p05/score_runs.py "$CLEAN_BATCH" "$@"
}
score "$OUT/sample" --sample-manifest "$SAMPLE"
score "$OUT/full"
score "$OUT/repeat" --partitions 17
```

开发机以 `verify_scores` 读三批 HDFS 导出，加 `--compare-local-full 本机全量批次目录` 逐键比跨版本字段，按 Worker、状态、原因核分组行数。 [集群验收](reports/p05/p05_t01_cluster_acceptance.json) · [HDFS 读回](reports/p05/p05_t01_hdfs_readback.json)

<a name="p05-replay"></a>

### P05-T02/T03 生命周期区间与回放

开发机用 Bash、Python 3。T02 读 `workflow_week` 检测沉寂、恢复、突发。完整周可判沉寂或突发，有活动的 `partial` 可结束沉寂；`unknown`、`before_first_observation` 中断连续性。T03 另读同批 `workflow_asof` 和同源 T01 评分。

```bash
P05_OUT=${P05_OUT:-.local/p05-replay}
mkdir -p "$P05_OUT"
batch_dir() { python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])'; }
```

**样本。** 沿用 P01 样本 `BATCH`。P03 清单仅记行数、字节数，取周表独跑 T02 得 22 段（`verified=false`）。评估窗含 59 个 `unknown` 工作流周，T03 预期报 `The evaluation period is not fully observed through its last complete week` 后退出。

```bash
P03_SAMPLE=$(python -m ghawtrace.feature_pipeline --runs-input "$BATCH" --output-root .local/p03-sample | batch_dir)
WEEK_ONLY=$(mktemp -d "$P05_OUT/sample-week.XXXXXXXX")
cp "$P03_SAMPLE/workflow_week.parquet" "$WEEK_ONLY/"
T02_SAMPLE=$(python -m ghawtrace.p05.lifecycle_pipeline --p03-batch "$WEEK_ONLY" --output-root "$P05_OUT/lifecycle" | batch_dir)
python -m ghawtrace.p05.backtest --p03-batch "$P03_SAMPLE" --lifecycle-batch "$T02_SAMPLE" --output-root "$P05_OUT/backtest"
```

**正式输入。** 其他副本可设 `P03`、`P05_SCORES`。T01 用集群原批次，Spark 4 复算值相同但分片摘要不同。

```bash
P03_REF=reports/p03/p03_t02_acceptance.json
P03_ID=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["p03_batch"])' "$P03_REF")
P03=${P03:-.local/p03/$P03_ID}
P05_SCORES=${P05_SCORES:-.local/group06-p05-FIx6sUOQ/full}
```

缺批次时，在课程网从 node1 取回。

```bash
NODE=root@10.176.62.226
SHARED=hdfs://10.176.62.230:9000/data/ghawtrace/group06_accept_xrxGyscu
T01_URI=$(python -c 'import json; print(json.load(open("reports/p05/p05_t01_hdfs_readback.json"))["hdfs_batch"])')
REMOTE_DIR=$(ssh "$NODE" mktemp -d)
INPUTS=$(mktemp -d "$P05_OUT/inputs.XXXXXXXX")
ssh "$NODE" hdfs dfs -get "$SHARED/$P03_ID" "$T01_URI" "$REMOTE_DIR" &&
  scp -r "$NODE:$REMOTE_DIR/$P03_ID" "$NODE:$REMOTE_DIR/${T01_URI##*/}" "$INPUTS/"
P03="$INPUTS/$P03_ID"
P05_SCORES="$INPUTS/${T01_URI##*/}"
```

**全量复跑。** P03 回执核周/截点表，T01 清单核 P02 来源及评分器 SHA-256。`43009afc…` 的 `lifecycle_intervals.parquet` 含 11,044 段，每段一行。先生成 `review_intervals.csv`、`review_runs.csv`，再按 `sample_key` 对齐入库裁决。判读表隐去分组，`pair_id` 仅在独立键表。

```bash
T02=$(python -m ghawtrace.p05.lifecycle_pipeline --p03-batch "$P03" --output-root "$P05_OUT/lifecycle" \
  --expect-p03 "$P03_REF" --report "$P05_OUT/p05_t02_acceptance.json" | batch_dir)
replay() {
  python -m ghawtrace.p05.backtest --p03-batch "$P03" --lifecycle-batch "$T02" --run-scores "$P05_SCORES" \
    --expect-p03 "$P03_REF" --expect-p02-batch app-20261125190005-0027_8644c332 --output-root "$P05_OUT/backtest" "$@"
}
R=reports/p05
replay --report "$P05_OUT/bootstrap.json"
replay --previous-interval-review "$R/p05_t03_interval_verdicts_v1.csv" --previous-interval-key "$R/p05_t03_interval_review_key.json" \
  --interval-verdicts "$R/p05_t03_interval_verdicts.csv" --run-verdicts "$R/p05_t03_run_verdicts.csv" --report "$P05_OUT/p05_t03_acceptance.json"
python -m ghawtrace.p05.parameter_evidence --p03-batch "$P03" --output "$P05_OUT/p05_t03_parameter_evidence.json"
```

T03 批次 `d6fe459c…`，12 周内报警 1,095 沉寂、339 突发、127 恢复。区间标记/对照人工阳性 35/40 对 5/31，run 高分 50/50 对随机 11/50。初始 `awaiting_review`、部分判读 `partial`，两类齐全为 `success`。逐周回放、低支持及截尾见 T03 回执，阈值敏感性见参数报告。[T02](reports/p05/p05_t02_acceptance.json) · [T03](reports/p05/p05_t03_acceptance.json) · [参数实验](reports/p05/p05_t03_parameter_evidence.json)

<a id="p06-parse"></a>
### P06-T01 执行日志解析

在仓库根目录使用 P01 成功批次及其解包根目录（含 `logs/*.tar`）。

```sh
python -m ghawtrace.p06.parse_logs \
  --attempt-index "$BATCH/attempt_index.parquet" \
  --input-root "$P01_INPUT" \
  --output .local/p06/attempt_parse.parquet
python -m unittest discover -s tests -p test_p06.py -v
```

`attempt_parse.parquet` 每个 attempt 一行，保留解析状态、成员、有效行数和错误类别。在内存解析原文并提供成员名、原行号，状态表只存定位与计数等元数据。T01–T03 均支持 `--max-line-bytes`、`--max-attempt-bytes`、`--max-members`。样本 294 条，115 成功、179 无目标、0 失败。[解析口径](technology_stack.md#p06-parser)

<a id="p06-fingerprint"></a>
### P06-T02 样本日志指纹与脱敏证据

沿用 T01 输入，每次导出指定新目录。

```sh
python -m ghawtrace.p06.fingerprint \
  --attempt-index "$BATCH/attempt_index.parquet" \
  --input-root "$P01_INPUT" \
  --output-dir .local/p06/t02-sample
python -m unittest discover -s tests -p test_p06.py -v
```

`attempt_fingerprint.parquet` 逐 attempt 记指纹，`log_evidence.parquet` 逐命中行记证据，manifest 记索引、规则版本和产物摘要。样本 115 个已解析 attempt 中，64 个有信号，共 694 行证据。T03 负责按 run 归并。[规则与限制](technology_stack.md#p06-fingerprint-contract)

<a id="p06-full"></a>
### P06-T03 课程全量日志指纹

使用 P02-T04 覆盖报告和 P07 结构化基线对应的 P01 全量批次。沿用解包根目录 `P01_INPUT`，下例从入库回执取 P01 `--mode full` 批次号。

```sh
P01_FULL=${P01_FULL:-.local/p01/$(python -c 'import json; print(json.load(open("reports/p06/p06_t03_acceptance.json"))["p01_batch"])')}
P06=$(python -m ghawtrace.p06.full_pipeline --batch "$P01_FULL" --input-root "$P01_INPUT" \
  --output-root .local/p06/full --workers 4 | python -c 'import json,sys; print(json.load(sys.stdin)["batch_dir"])')
python -m unittest discover -s tests -p 'test_p06*.py' -v
```

成功目录 `P06` 可直接传给 P07 的 `--fingerprints`。其中含逐 attempt 状态与指纹、逐 run 指纹、带行号的脱敏证据及 manifest。原包、全文及批次留在实验目录或组内存储。[全量验收](reports/p06/p06_t03_acceptance.json) · [归并与可见时间](technology_stack.md#p06-full-contract)

<a id="p07-review"></a>
### P07 归档候选、评分与盲审

开发机用 Python 3、已验 P01 全量索引、P03 截点、P05-T01 集群评分。两模式从同批全量数据选 run。`DATA_ROOT` 默认取主工作树 `.local`；另存时指定批次根，或分别设 `P01/P03/P05`。[依赖](requirements.txt) · [输入摘要与环境](reports/p07/p07_structured_acceptance.json)

```sh
export DATA_ROOT="${DATA_ROOT:-$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/.local}"
P01="${P01:-$DATA_ROOT/p01/full-7ad7075ddaffa6b22dbc62527fef47fd39aec7373769c1ea70be6c2ce1b76ceb}"
P03="${P03:-$DATA_ROOT/p03/p03-76f186f28bf8fb2208a4b1af2faab4df8011073df778eab7bd3f995dee9063b2}"
P05="${P05:-$DATA_ROOT/group06-p05-FIx6sUOQ/full}"
OUT="$DATA_ROOT/p07/course-joint"
mkdir -p "$OUT"
batch_path() { python -c 'import json,sys; print(json.load(open(sys.argv[1]))["batch_dir"])' "$1"; }
run_baseline() {
  python -m ghawtrace.p07.pipeline --mode "$1" --p01 "$P01" --p03 "$P03" --p05 "$P05" \
    --output-root "$OUT/batches" > "$OUT/$1.json" &&
  python -m ghawtrace.p07.verify "$(batch_path "$OUT/$1.json")" --output "$OUT/$1-verified.json"
}
run_baseline sample && run_baseline full &&
  python -m ghawtrace.p07.review prepare --batch-dir "$(batch_path "$OUT/full.json")" --output-root "$OUT/reviews"
```

| 模式 | 归档候选 run | 训练 | 验证 | 评估 | 结构化排名合计 |
|---|---:|---:|---:|---:|---:|
| `sample`（`run_id % 10 == 0`） | 3,127 | 754 | 1,197 | 1,136 | 3,087 |
| `full`（全部归档） | 30,393 | 7,419 | 11,790 | 10,624 | 29,833 |

按评分时间切分，仅训练段拟合。4,112,526 个 run 中 4,082,133 个无归档，余下 30,393 个有 30,427 个非空 ZIP；87 个缺截点、473 个缺 P05 历史。候选表留排除原因。仅结构化时联合排名为空，两模式盲审均为 `waiting_for_p06`。[结构化基线回执](reports/p07/p07_review_status.json)

沿用 [T03](#p06-full) 返回的 `P06`，或指定组内同批目录（含 `manifest.json`、`run_fingerprint.parquet`、`log_evidence.parquet`）。在共同样本重训两套模型并制作盲审包。[指纹与消融口径](technology_stack.md#p07-model)

```sh
python -m ghawtrace.p07.pipeline --mode full --p01 "$P01" --p03 "$P03" --p05 "$P05" \
  --fingerprints "$P06" --output-root "$OUT/batches" > "$OUT/paired.json"
PAIRED=$(batch_path "$OUT/paired.json")
python -m ghawtrace.p07.verify "$PAIRED" --output "$OUT/paired-verified.json"
python -m ghawtrace.p07.review prepare --batch-dir "$PAIRED" --evidence-dir "$P06" \
  --output-root "$OUT/reviews" > "$OUT/packet.json"
REVIEW=$(batch_path "$OUT/packet.json")
python -m ghawtrace.p07.blind_handoff --review-dir "$REVIEW" --evidence-dir "$P06" --output "$OUT/P07-独立盲审.zip"
```

**可选人工盲审。** `prepare` 重接 P06、重训并核三表。抽样均无定位返回 `awaiting_p06_evidence`；有定位时为 `awaiting_blind_review`。只交屏蔽排名的 ZIP，协调人保留 `private/key.jsonl` 与 manifest。实际判读者用 `verdicts.template.jsonl` 填异常、正常或证据不足，前两类引用从 1 起的定位。收到实名盲判确认后设 `FILLED`、`REVIEWER` 执行下例。任一组均无可裁决案例记 `insufficient_evidence`，入榜与消融归因口径见[技术栈](technology_stack.md#p07-model)及[模拟回执](reports/p07/p07_fixture_checks.json)。

```sh
python -m ghawtrace.p07.review finalize --review-dir "$REVIEW" --verdicts "$FILLED" \
  --reviewer "$REVIEWER" --attest-blind-review --output-root "$OUT/verdicts"
```

<a id="p07-ai-review"></a>

### P07-T03 的 AI 证据复核

刘陈昱署名报告，Codex 依据盲包判读，已知组级统计和一个盲样外案例。`f3d0f4e` 先固定逐例判断，再揭盲。两组各 12 例，上升组 10 例、对照组 4 例有定位。46 条摘录仅见内部重试，24 例均证据不足。另查全部 14 个新入榜 run，共 597 行重试证据，平台一次 attempt，9 个失败、5 个成功；移除内部重试后均回落，13 个退出前 20。真实异常与误报数未知。[冻结判断](reports/p07/p07_t03_codex_blind.json) · [正式模型](reports/p07/p07_course_paired.json) · [逐例复核](reports/p07/p07_t03_evidence_audit.json)

沿用上节变量，从模型、盲包及冻结判断重建署名回执。

```sh
python -m ghawtrace.p07.evidence_audit --frozen reports/p07/p07_t03_codex_blind.json \
  --model "$PAIRED" --p06 "$P06" --p01 "$P01" --packet "$REVIEW" --output "$OUT/evidence-audit.json"
cmp "$OUT/evidence-audit.json" reports/p07/p07_t03_evidence_audit.json
```

<a name="p08-replay"></a>

### P08 从教师原件复跑并打开查询

开发机须能 SSH 到 node1。在仓库根目录用 Bash，激活 Python 3.12 环境，执行 `python -m pip install -r requirements-p08.txt`。全量复跑读解包的 `runs/*.parquet`、`logs/*.tar`，由 node1 提交 Spark 2 作业，node5 HDFS 单建目录，结果导回本机。已有导出可从配置开始。本机样本和集群全量配置分别为 `.local/p08/sample.json`、`.local/p08/basic/query.json`。

```bash
P08_SOURCE=${P01_INPUT:-"$PWD/.local/ghawtrace"}
mkdir -p .local
P08_RUN=$(mktemp -d "$PWD/.local/p08-run.XXXXXXXX")
NODE=root@10.176.62.226
python -m ghawtrace.p08.replay --source "$P08_SOURCE" --output "$P08_RUN" --node "$NODE"
python -m ghawtrace.p08.verify_replay "$P08_RUN" --raw-runs "$P08_SOURCE/runs" \
  --supplement "$P08_RUN/supplement" --output "$P08_RUN/checked.json"
```

每轮用空目录。密码登录可设 `P08_CTL=$(mktemp -d)/node1`，执行 `ssh -MNf -S "$P08_CTL" -o ControlPersist=30m "$NODE"`，给 `replay` 加 `--control "$P08_CTL"`。分步版本、代码摘要、耗时见 `replay.json`，失败查同名日志。脚本含同批 24/200 分区、Spark 2 读回评分四个 UTC 字段及 `checked.json`。第二条可独立复核。P05-T03 重算抽样与回放，按键复用原单人裁决。

`P08_RUN`、`P08_REPEAT` 指向同原件的两次输出。下例核各轮 Spark 应用，逐键比画像、评分及区间，报告聚类一致率与调整兰德指数（ARI）。[首轮全量回执](reports/p08/p08_t01_base_acceptance.json) · [双批次比较](reports/p08/p08_t01_replay_comparison.json)

```bash
python -m ghawtrace.p08.compare_runs "$P08_RUN" "$P08_REPEAT" --raw-runs "$P08_SOURCE/runs" \
  --output .local/p08-replay-comparison.json
```

**全量查询。** `P08_RUN` 指向成功输出。用同轮 P01、P03、P04 Spark 主跑、P05-T01/T02 和回执生成本机配置；访问终端给出的地址，选工作流或输入 run ID。

```bash
python -m ghawtrace.p08.configure --mode full --p01 "$P08_RUN"/p01/full-* --coverage-report "$P08_RUN/coverage.json" --p03 "$P08_RUN"/p03/p03-* \
  --p03-report "$P08_RUN/p03-report.json" --p04 "$P08_RUN/clusters-full" --spark-prototypes "$P08_RUN/p04-reports/p04_prototypes.json" \
  --scores "$P08_RUN/scores" --lifecycle "$P08_RUN"/lifecycle/p05-lifecycle-* --output "$P08_RUN/query.json"
python -m ghawtrace.p08.query --config "$P08_RUN/query.json" --run-id 29189310525 --run-id 16963156550
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config "$P08_RUN/query.json"
```

**样本查询。** 沿用 P01 的 `BATCH`、P03/P04 的 `P03_SAMPLE`、`P04_SAMPLE` 和 P05 的 `T02_SAMPLE`。`SCORES_SAMPLE` 用 T01 样本批次（含 `manifest.json` 和 `run_scores/`），默认取本机导出。课程网按回执 `cluster_handoff.batches.sample.hdfs_batch` 在 node1 用 `hdfs dfs -get` 导出，再用 `scp -r` 下载。[T01 集群回执](reports/p05/p05_t01_cluster_acceptance.json)

```bash
SCORES_SAMPLE=${SCORES_SAMPLE:-.local/group06-p05-FIx6sUOQ/sample}
python -m ghawtrace.p08.configure --mode sample --p01 "$BATCH" --p03 "$P03_SAMPLE" --p04 "$P04_SAMPLE" \
  --scores "$SCORES_SAMPLE" --lifecycle "$T02_SAMPLE" --output .local/p08/sample.json
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/sample.json
```

**基础查询。** 三例评分、归档及区间见[正式演示表](#p08-course-demo)。基础配置定位到 TAR 内 ZIP。全量用当轮 Spark 2 主跑原型，747-run 样本用本机 scikit-learn；样本中前两例（29189310525、16963156550）均无候选区间。 [样本查询](reports/p08/p08_t02_sample.json) · [全量查询](reports/p08/p08_t02_full.json)

P08 定向回归运行 `python -m unittest discover -s tests -p 'test_p08*.py' -v`，包括跨仓库同名路径、重复键、错误原型批次和界面导航。

<a id="p08-advanced"></a>
### P08 日志证据和模型排名

`configure --from-config` 复用配置，保存前校验来源与产物。可分别或同时加 `--p07`、`--p06` 查排名、日志。P07 两模式均读固定全量 P01/P03/P05，匹配本机 `.local/p08/full.json`。集群两轮各有新的 P02 批次。新检出可沿用 [P07](#p07-review) 的 `P01/P03/P05`、[P04](#p04-clustering) 的本机全量 `SKLEARN_LOCAL` 及 [P05](#p05-replay) 的正式 `T02`，从同批产物生成基础配置。

```bash
BASE=${BASE:-.local/p08/full.json}
if [ ! -f "$BASE" ]; then
  python -m ghawtrace.p08.configure --mode full --p01 "$P01" --p03 "$P03" --p04 "$SKLEARN_LOCAL" \
    --scores "$P05" --lifecycle "$T02" --output "$BASE"
fi
STRUCTURED=${STRUCTURED:-$(batch_path "$DATA_ROOT/p07/course-joint/full.json")}

python -m ghawtrace.p08.configure --from-config "$BASE" --p07 "$STRUCTURED" --output .local/p08/structured-query.json
python -m ghawtrace.p08.query --config .local/p08/structured-query.json --run-id 34007523552
```

沿用 P07 的 `batch_path` 和 `DATA_ROOT`；也可将 `STRUCTURED` 设为已有全量基线目录。课程基线 `p07-1c10316016c73b9e50eb11162eae172b5dc469dc9ff9e0c0bbd052a321d2245f` 的该例排 948 / 10,624，联合列为空。只加 `--p06 "$P06"` 时，查询 `33147073690 --attempt 1` 得 3 行。联合配置可用 `--attempt` 筛选、`--evidence-offset` 从 0 分页，查成员、原始行号、标签与脱敏摘录。

```bash
python -m ghawtrace.p08.configure --from-config "$BASE" --p06 "$P06" --p07 "$PAIRED" --output .local/p08/paired-query.json
python -m ghawtrace.p08.query --config .local/p08/paired-query.json --run-id 34007523552 --attempt 3 --evidence-limit 25
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/paired-query.json
```

**模拟回归。** 仓库根设 `P07_TREE="$PWD"`，沿用 `BASE/STRUCTURED`。课程候选与模拟指纹可复跑七类日志状态、双排名及错批拒绝。模拟 run `34007523552` 在 13 个评估 run 中由第 1 至第 2。[模拟环境变量与完整命令](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/cf544ac88a3c42bb375722a6c1af302ec01c9dae/README.md#L529-L547) · [七例回执](reports/p08/p08_t02_advanced_checks.json)

<a id="p08-course-demo"></a>

### P08 正式课程演示与两人复核

开发机激活 P08 环境。可直接打开现有配置，或令 `BASE_RUN` 指向已验全量目录（含 `query.json/checked.json/replay.json`），`RAW` 指向解包根（含 `runs/`、`logs/`），`DEST` 为两者外尚不存在的目录。默认用当前 P06/P07，可分别用 `--p06-code`、`--p07-code` 指定检出。

```bash
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/course-final/query.json
```

```bash
python -m ghawtrace.p08.replay_advanced --base-config "$BASE_RUN/query.json" --input-root "$RAW" --output "$DEST"
python -m ghawtrace.p08.query --config "$DEST/query.json" --run-id 33615349231 --attempt 1 --evidence-limit 1
python -m ghawtrace.p08.query --config "$DEST/query.json" --run-id 29189310525 --run-id 16963156550 --run-id 17621116514
```

| run ID | 同批演示预期 |
|---|---|
| 33615349231 | 评估段 5,622 个 run，结构化第 797、联合第 5。attempt 1 的 149 行证据中，首条在 `4_agent.txt` 第 1748 行；工作流无区间告警。 |
| 29189310525 | 4 个归档 attempt，耗时主导评分约 0.99808。有效日志未命中指纹；训练段排名 42 → 38。 |
| 16963156550 | 已跳过，无评分、无归档，该工作流仍有 1 个区间告警。 |
| 17621116514 | 单次运行原型，历史支持不足，无告警、无归档。 |

黄志成在 Windows 独立复核 Worker、分区、HDFS 与四例。正式演示的有效日志仅覆盖全部 run 的约 0.388%。 [集群续跑](reports/p08/p08_t01_course_advanced.json) · [演示回执](reports/p08/p08_course_demo.json)

`REF` 为固定课程参考配置（本机 `.local/p08/course-query/query.json`）。第一条核六表、CLI 四例、Streamlit 页面及错批拒绝。后两条在首轮导出执行黄志成的五项原 SQL 并逐字节比对；原始分片取 `$RAW/runs`。[复核分工与局限](history.md#p08-delivery)

```bash
python -m tests.check_p08_course_demo --reference "$REF" --replay "$DEST/query.json" --output "$DEST/demo-check.json"
python -m tests.check_p08_duckdb_case --base-run "$BASE_RUN" --raw-runs "$RAW/runs" > "$DEST/duckdb-case.json"
cmp "$DEST/duckdb-case.json" reports/p08/p08_t03_crosscheck.json
```

### 教师脚本双分片抽查（可选）

macOS/Linux 用 `unar` 解前两片，教师脚本 `iter_shards` 投影 run ID、触发、结论、创建时间、尝试数；pandas 应得 2 × 25,000 行。安装 DuckDB，将 `RUNS_DIR` 指向 165 片，`read_runs.query("SELECT count(*) AS n FROM runs")` 应得 4,112,526。[双分片完整命令](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/cf544ac88a3c42bb375722a6c1af302ec01c9dae/README.md#L556-L580)

## 系统设计与开发顺序

创建范围 2025-08-14 至 2026-09-21 UTC，评分更新截至 2026-10-17。 [分工表](plan.md) · [正式复核单](#p08-course-demo) · [课程索引](technology_stack.md#课程资料与查阅路径) · [Git 规则](AGENTS.md)

## 课程交付

总评平时 20%、PJ 80%（`week1.1.大数据分析技术.pptx` 第 36 页）。每组至多六人，集群搭建环境，报告与系统演示共 20–30 分钟。PPT 列成果、过程、数据集、经验、分工，每人展示实现与证据。提交**源代码及使用说明、PPT、项目文档**，期限与入口依教师通知。
