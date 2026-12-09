# Agent 运行行为画像与异常发现

大数据分析技术第 6 组使用 GH-AWTrace 分析 11,396 个 GitHub 工作流的 4,112,526 次运行，识别运行习惯、沉寂与突发，并从异常候选的排名追查日志证据。

**课堂材料**　[源码及使用说明](submission/01-源码及使用说明/使用说明.md) · [课堂汇报总稿](submission/02-PPT/第6组-课堂汇报.pptx) · [项目报告](submission/03-项目文档/项目报告.pdf)。截至 2026-12-09，三类材料已就位。总稿共 66 页，第 6–63 页完整串联[八份分项稿](submission/02-PPT/)。刘陈昱负责最终核收，万明浩组织 20–30 分钟演练并提交。[任务与分工](plan.md#p09)

<a id="p08-course-demo"></a>

## 看一次演示

按随包使用说明可直接浏览四个案例。要查询整批数据，在开发机用 Python 3.12 安装依赖，并指向本机已有的完整批次配置。从原件生成配置见[全量复跑](technology_stack.md#full-replay)。

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-p08.txt
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/course-final/query.json
```

打开终端给出的网址，按 run ID 查询 `33615349231`，选择 attempt 1。加入日志后，它在 5,622 个评估 run 中从第 797 升至第 5。首条内部重试位于 `4_agent.txt` 第 1748 行。日志解释了排名变化，判定真实异常仍需更多证据。[案例结果](reports/p08/p08_course_demo.json)

## 开发者第一次运行

沿用上述环境，将课程群分发的两个 RAR [解到同一目录](technology_stack.md#local-checks)，使其包含 `runs/*.parquet`、`logs/*.tar`。在仓库根目录执行：

```sh
P01_INPUT="$PWD/.local/ghawtrace"
python -m ghawtrace.pipeline --input-root "$P01_INPUT" --output-root .local/p01 --mode sample
```

输出的 `batch_dir` 中，`runs_input.parquet` 有 747 个 run，`attempt_index.parquet` 有 294 个归档 attempt。同一输入二跑返回 `reused: true`。

[技术栈、表与命令](technology_stack.md) · [实验与验收历史](history.md) · [协作规则](AGENTS.md) · [数据来源与许可](THIRD_PARTY_NOTICES.md)
