# Agent 运行行为画像与异常发现

大数据分析技术第 6 组用 GH-AWTrace 分析了 11,396 个 GitHub 工作流的 4,112,526 次运行。系统能查一个工作流平时多久跑一次、哪段时间突然沉寂，也能从一次耗时异常的运行追到具体的日志行。

**当前进度（2026-12-09）**　源码、使用说明和[项目报告](submission/03-项目文档/项目报告.pdf)已就绪。[课堂汇报总稿](submission/02-PPT/第6组-课堂汇报.pptx)共 66 页，全程顺序放映。第 2 页列出课程任务和对应阶段，第 6–63 页完整串联 P01–P08，最后三页为项目结论、小组经验和致谢。[八份分项稿](submission/02-PPT/)保留供各成员使用。刘陈昱核收三类材料，万明浩组织 20–30 分钟演练。[P09 分工](plan.md#p09)

<a id="p08-course-demo"></a>

## 看一次演示

第一次看项目，可以按[提交版使用说明](submission/01-源码及使用说明/使用说明.md)直接浏览四个随包案例。要查询完整批次中的其他运行，以下命令从仓库根目录启动开发版。macOS/Linux 先用 Python 3.12 建立环境。

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-p08.txt
```

已有组内演示批次时，确认 `query.json` 及它引用的数据目录都在本机，然后运行下行，打开终端显示的网址。示例用本组的目录；首次从原件生成配置见[全量复跑](technology_stack.md#full-replay)。

```sh
python -m streamlit run ghawtrace/p08/app.py --server.address 127.0.0.1 -- --config .local/p08/course-final/query.json
```

在查询页侧栏选「按 run ID」，输入 `33615349231`，再选「证据 attempt」里的 `attempt 1`。只用运行指标时，它在 5,622 次评估运行中排第 797；加上日志后升至第 5。日志里，第一条内部重试记录在 `4_agent.txt` 第 1748 行。排名变化能说明日志如何影响模型，这次运行是否真的异常仍缺证据。[四个案例的实测结果](reports/p08/p08_course_demo.json)

## 开发者第一次运行

跑小样本只需开发机和教师数据。沿用上面的 Python 环境，将 `runs.rar`、`logs.rar` 解压到同一目录，使其下有 `runs/*.parquet` 和 `logs/*.tar`。将 `P01_INPUT` 指向该目录。

```sh
P01_INPUT="$PWD/.local/ghawtrace"
python -m ghawtrace.pipeline --input-root "$P01_INPUT" --output-root .local/p01 --mode sample
```

命令会打印批次目录 `batch_dir`。其中 `runs_input.parquet` 有 **747 次运行**，`attempt_index.parquet` 有 **294 次归档尝试**；同一输入再跑会返回 `reused: true`。原始数据由课程群分发。[解包与测试命令](technology_stack.md#local-checks)

## 项目文档

| 想查什么 | 去哪里 |
|---|---|
| 谁负责、还有什么要交 | [任务与验收](plan.md) |
| 数据表怎么连、各阶段怎么跑 | [技术栈与复跑入口](technology_stack.md) |
| 实验结果、失败修正、结论局限 | [开发与验收记录](history.md) |
| 分支、提交权限与署名 | [协作规则](AGENTS.md) |
| 数据引用、依赖版本与许可 | [第三方声明](THIRD_PARTY_NOTICES.md) |
