# 开发与验收记录

各阶段的负责人、输入、关键修正和最终实测按日期列在下文。复跑用[技术手册](technology_stack.md#按阶段复核)，当前待办见[计划](plan.md#p09)。逐次试验的命令、应用号、SHA-256、耗时和失败输出保存在 [P08 交付时的完整日志](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/history.md)。离线可用 `git show 737321c:history.md` 阅读。

<a id="p00"></a>

## 11 月 20–21 日 · 立项与输入

**P00。** 开发助手核对项目课件第 4–6 页、腾讯文档的六人五机分组、教师原件与论文。实读 165 个 Parquet（19 列）：4,112,526 个唯一 run、2,969 个仓库、11,396 个有记录的工作流。课程包 92 个 TAR 有 30,427 个非空 ZIP，覆盖 30,393 个 run、475 个工作流。源表另登记 561,367 个有归档的 run，两种覆盖口径分别记录。刘陈昱账号提交六文档初版 `3b961e2`。[课程索引](technology_stack.md#课程资料与查阅路径) · [数据出处](THIRD_PARTY_NOTICES.md)

<a id="p01-acceptance"></a>

**P01 · 刘陈昱主责，开发助手实现与复核。** 从同批原件生成 747-run 样本（294 个归档 attempt、12 个完整工作流）。样本直接左连 attempt 得 750 行，先按 run 汇总则保留 747 行。换目录重建两表字节一致；双进程仅发布一批，中断后重试成功。[运行方法](README.md#开发者第一次运行) · [边界测试](tests/test_p01.py)

<a id="p02-revisions"></a>

## 11 月 22–27 日 · 集群清洗与工作流画像

**P02 · 万明浩（T01–T03、T05），刘陈昱（T04）。** node1 调度，node2–4 实际计算，node5 提供 HDFS。原片 ZSTD 在 Spark 2 读取失败，转为 13 列 Snappy。首轮错隔离了 257 个未完成 run；修正后两轮均保留 4,112,526 行、隔离 0，257 行分布于 149 个工作流。故障注入验证发布中断后旧批次可读。分区实验 200/24 均得 10,302 行、相同摘要，耗时 30.410/21.607 秒。T04 用 P01 索引对账实际 TAR，按同仓唯一 run 算覆盖，188 个 UTC 月 × 事件分组均可回溯。[清洗一](reports/p02/p02_t03_run1_report.json) · [清洗二](reports/p02/p02_t03_run2_report.json) · [200 分区](reports/p02/p02_t05_p200_report.json) · [24 分区](reports/p02/p02_t05_p24_report.json) · [覆盖](reports/p02/p02_t04_coverage.json)

<a id="p03-cluster"></a>

**P03 · 黄志成主责，刘陈昱协作 T02。** 修正非完整样本中观测前周误记、未来结果泄漏和样本清单变动。用正式 P02 批次 `app-20261125190005-0027_8644c332` 的 36 个分片重建四表。三 Worker 双跑，11,396 × 106 画像通过逐键对账和 11 项检查；连续周面板 672,364 行，历史截点 206,141 行。四表发布 HDFS，以 Spark 2 验行数、UTC 字段类型与极值。[主跑](reports/p03/p03_t02_acceptance.json) · [复跑](reports/p03/p03_t02_repeat.json) · [HDFS 读回](reports/p03/p03_t02_hdfs_readback.json)

## 11 月 27 日至 12 月 2 日 · 评分、聚类与回测

**P05-T01 · 刘陈昱主责，Codex 协助实现与复核。** 同批清洗表上，三 Worker 两次全量评分均得 4,112,526 个唯一 run；与开发机 Spark 4 逐键比 20 个业务字段零差异。Python 独立复算 747 个样本及正常、突增、零 MAD、平台重试四例。补上按节点、状态、原因核落盘分组，能检出节点总数相符但分组错配。9 月 21 日后仍有评分更新时间，最晚为 10 月 17 日 04:33:42 UTC。[评分与复算](reports/p05/p05_t01_cluster_acceptance.json) · [时间读回](reports/p05/p05_t01_hdfs_readback.json)

<a id="p04-clustering"></a>

**P04 · 季雨昊。** 11 月 28 日完成六簇和单次运行组。按 10,210 个多运行工作流拟合，1,186 个单次运行工作流单列。集群 Python 2 缺 NumPy，改用 JVM MLlib 和 Spark SQL。K=6、种子 42 时主跑轮廓系数 0.2317，跨引擎 ARI 0.9948，24/17 分区复跑 ARI 0.9896。11 月 30 日复审补上中心距离独立复算、无效数值拒绝、键集与独立复跑校验。报告含每组原始单位指标、三个代表及边界反例。[集群验收](reports/p04/p04_cluster_acceptance.json) · [选 K](reports/p04/p04_k_selection.json) · [原型](reports/p04/p04_prototypes.json)

<a id="p05-lifecycle-acceptance"></a>

**P05-T02/T03 · 龙启波，刘陈昱交叉复核。** 固定周面板上检测到 11,044 段。评估窗沉寂/突发/恢复报警 1,095/339/127 次。旧回填表的周序列曾被 Excel 改成千分位，改用文本重判，71 行中仅 I0059 的最终裁决改变。40 个标记区间中 35 个被判真实变化；31 个对照中 5 个，可判对照为 5/16。高分与随机 run 各抽 50 个，判异常 50/50 对 11/50。结果限单人小样本判读。12 月 2 日 PR #6 合入固定分支。[区间验收](reports/p05/p05_t02_acceptance.json) · [时间回测](reports/p05/p05_t03_acceptance.json) · [参数实验](reports/p05/p05_t03_parameter_evidence.json)

<a id="p08-first-run"></a>

## 12 月 2 日 · 集成首跑与任务交接

**P08-T01 · 刘陈昱主责，Codex 实跑。** 从教师原件做两轮独立 Spark/HDFS 基础复跑，应用尾号 0048–0054、0055–0061。首轮曾缺 HDFS 来源清单，补同批四表摘要与读回记录。两轮 P03 四表、4,112,526 行 P05 评分业务列、11,044 行区间逐键相同。P04 两轮主跑赋类相同，改用 17 分区后各有 45 个多运行工作流改类。旧单人判读按样本键沿用。[首轮](reports/p08/p08_t01_base_acceptance.json) · [二轮](reports/p08/p08_t01_repeat_acceptance.json) · [双批次对账](reports/p08/p08_t01_replay_comparison.json)

<a id="p08-two-person"></a><a id="p08-personal"></a>

**P08-T02/T03。** 调整为刘陈昱负责集成、查询页及反向复算，黄志成独立核验 Worker、分区、HDFS 与案例。最初三个运行案例只能定位到归档 ZIP；模拟指纹用于验证页面。后来接入正式 P06/P07 并加入第四例，正式结果见下文。[初版全量查询](reports/p08/p08_t02_full.json) · [模拟检查](reports/p08/p08_t02_advanced_checks.json)

## 12 月 2–4 日 · 日志解析与联合模型

**P06 · 张锦稷主责，Codex 参与 PR #7 修订与回归。** 294 个样本 attempt 中，115 个解析成功、179 个无目标，得到 694 行证据。全量重读 92 个 TAR，30,427 个 attempt 均有状态，15,943 个唯一 run 有有效日志（约占全部运行的 0.388%），其中 6,667 个命中指纹，得到 49,476 行脱敏证据。修正围栏引用、重复路径、超限解析和零可用覆盖；零可用反例仍能发布 5 个 attempt、3 个 run 和空证据表。正式三表摘要复现，下游同批读回通过。[全量回执](reports/p06/p06_t03_acceptance.json)

**P07 · 刘陈昱主责并署名，Codex 实跑与判读。** 12 月 2 日先建仅含结构化指标的基线。12 月 4 日接入正式指纹，共同样本 15,605 个 run，训练/验证/评估 4,547/5,436/5,622。两模型 Top-20 重合 6 个。先固定 24 例盲判再揭盲，上升组与对照组各 12 例均证据不足。另查全部 14 个新入榜者，移除内部重试特征后全部回落，13 个退出前 20；真实异常数和误报率仍未确定。报告记明 AI 判读，保留原判断与盲包证据。[正式模型](reports/p07/p07_course_paired.json) · [冻结判断](reports/p07/p07_t03_codex_blind.json) · [揭盲与复核](reports/p07/p07_t03_evidence_audit.json)

**P08-T02 · 刘陈昱主责，Codex 实跑。** 在首轮集群导出上，用同轮索引重建 P06 并重训 P07。与参考批次比较，三张指纹/证据表和三张候选/排名/消融表逐字节一致。CLI、Streamlit 页面验证四例及混批拒绝。[续跑回执](reports/p08/p08_t01_course_advanced.json) · [案例与页面检查](reports/p08/p08_course_demo.json)

<a id="p08-independent"></a>

## 12 月 5–6 日 · 两人交叉复核与 P08 交付

**12 月 5 日 · 黄志成。** 在 Windows 11 独立核首轮导出。node2/3/4 的评分实产各 1,457,696/1,647,070/1,007,760 行，聚类实产 1,682/7,595/2,119 行。24/200 分区摘要、HDFS 四列 UTC 时间和四例 CLI 结果均与回执相符。Windows 的 P07 排名表、消融表与参考文件摘要不同；仅有四例结果和文件摘要，尚未确定全表差异的行、列或原因。[原 SQL](reports/p08/p08_t03_duckdb_case.sql) · [独立核验原录与 SHA-256](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/blob/737321c25917583727d3299203a0974e73215f4d/history.md#p08-independent)

<a id="p08-delivery"></a>

**12 月 6 日 · 刘陈昱主责，Codex 受托在 macOS 反向复现。** DuckDB 2.0.1 的 Python 入口和官方 CLI 均复现黄志成五项 SQL。目标 run `29189310525` 得 0.9980805075747837，在 1,655,639 个可评分 run 中排第 24,253。其工作流共 1,102 次运行，其中 135 个 run 有归档、共 142 个 attempt，两种归档口径逐 run 核对零差异。换二轮导出会被拒。[交叉复核回执](reports/p08/p08_t03_crosscheck.json)

本轮用已有集群导出核 Worker 与 HDFS，在开发机从原始 TAR 重建进阶六表。四例覆盖排名与脱敏行、四次尝试零命中、跳过无归档、单次运行无告警。原配置重现演示回执；新跑仅清单时间衍生的追溯字段变化。含 Spark 回归在 P08 与主线各 244 项通过，提交 `737321c` 合入主线并同步十个分支。P09 三项待办见[计划](plan.md#p09)。

**同日 · 文档整理。** 刘陈昱委托 Codex 在 `main` 重整六份文档。README 提供演示与小样本，阶段命令集中在技术手册，核对了 140 个跟踪文件与 34 个任务的勾选状态。按新入口重建样本（747 个 run、294 个 attempt），在独立 Python 3.12 环境复现四例演示，五项 SQL 与交付回执一致，244 项回归通过。详细历史和原验收条件可按[压缩前的固定版本](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/tree/737321c25917583727d3299203a0974e73215f4d)检索。

**同日 · P09 分工澄清。** 据项目课件第 5–6 页，把 T02 的组内简称“课程报告”改为“汇总课堂汇报内容”。黄志成汇总 PPT 内容与演示案例，刘陈昱按教师列出的三项材料核收。[P09 分工](plan.md#p09)

<a id="p09-package"></a>

**同日 · P09-T01 提交目录。** 刘陈昱委托 Codex 按三类提交物建目录。01 有[源码包与使用说明](submission/01-源码及使用说明/)；02、03 待放小组 PPT、项目文档。源码、测试、实验结果与依赖逐文件核对 `d97aa40`，加上使用说明和第三方声明共 134 个文件。在仓库外解压，用课程原件得到 747 个 run、294 个 attempt，二跑复用；244 项测试通过，用既有正式批次复现四个演示案例。

后续源码或说明变动时，先提交相应文件，再在仓库根目录重建源码包并解压复核：

```sh
git archive --format=zip --prefix=GH-AWTrace/ --add-file=submission/01-源码及使用说明/使用说明.md \
  -o submission/01-源码及使用说明/GH-AWTrace.zip HEAD -- ghawtrace tests reports requirements.txt requirements-p08.txt THIRD_PARTY_NOTICES.md
```
