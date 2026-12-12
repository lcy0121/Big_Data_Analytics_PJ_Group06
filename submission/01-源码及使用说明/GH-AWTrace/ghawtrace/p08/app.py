"""Browse the included cases, or pass --config PATH to query a full batch."""
import argparse
from collections import Counter
import datetime as dt
from pathlib import Path

import duckdb
import plotly.graph_objects as go
import streamlit as st

from ghawtrace.p08.query import EVIDENCE_PAGE_SIZE, Explorer, read_json


ALARM_NAMES = {"dormancy": "沉寂", "burst": "突发", "recovery": "恢复"}
STATE_NAMES = {"complete": "完整周", "partial": "不完整周",
               "unknown": "缺少周记录", "before_first_observation": "首次运行前"}
MODE_NAMES = {"sample": "样本", "full": "全量"}
COURSE_PROTOTYPE_NAMES = {
    "日常定时高失败短任务": "日常定时、耗时短、失败率高",
    "Webhook事件驱动常规耗时低失败任务": "Webhook 触发、较少失败",
    "高频日常定时较长耗时混合结果任务": "高频日常定时、较长耗时",
    "低频周期性定时高失败任务": "低频定时、失败率高",
    "Webhook高频触发且高跳过短任务": "Webhook 高频触发、经常跳过",
    "UTC深夜定时高失败任务": "UTC 凌晨定时、失败率高",
    "单次运行（观测期仅见1次）": "单次运行",
}
SCORE_REASONS = {
    "longer_elapsed": "耗时高于历史中位数", "shorter_elapsed": "耗时低于历史中位数",
    "unusual_retries": "总分取自平台尝试次数这一项", "elapsed_and_retries": "耗时和平台尝试次数两项得分相同",
    "within_baseline": "能计算的各项得分均为零", "insufficient_history": "可供比较的历史记录太少，无法评分",
    "missing_metrics": "缺少耗时和平台尝试次数", "not_completed": "运行尚未完成", "skipped": "这次运行被跳过，仍算一次工作流活动",
    "invalid_update_time": "更新时间无效", "missing_conclusion": "运行结论缺失",
}
EVIDENCE_STATES = {
    "missing_fingerprint": "找到了日志压缩包，还没有解析结果。",
    "unparsed": "找到了日志压缩包，程序未能读出其中的执行日志。",
    "no_eligible_lines": "程序读到的日志中没有可供统计的文本。",
    "no_match": "程序没有从有效日志中识别出内部重试、服务方报错、工具调用被拒或报告未完成的记录。",
    "partial_no_match": "程序只读出了部分日志，未从中识别出内部重试、服务方报错、工具调用被拒或报告未完成的记录。",
    "hit_without_evidence": "统计表记有相关事件，缺少对应的日志摘录。",
    "evidence_available": "下表列出了相关的日志摘录和原文位置。",
    "context_only": "可以查看日志摘录，四类事件的计数均为零。",
    "evidence_without_fingerprint": "保留了日志摘录，缺少事件统计。",
    "context_without_usable_fingerprint": "保留了日志摘录，现有数据不足以统计事件。",
}
GATEWAY_RETRY_CASE = 33615349231
GATEWAY_RETRY_NOTE = "这次运行的 149 行重试记录都来自网关健康检查。"
SPLIT_NAMES = {"train": "训练段", "validation": "验证段", "evaluation": "评估段"}


EVENT_NAMES = {
    "internal_retry": "内部重试", "provider_error": "服务方报错",
    "tool_denial": "工具调用被拒", "incomplete_report": "报告未完成",
}


def event_names(columns):
    groups = (name.removeprefix("fp_").removesuffix("_per_100_lines").removesuffix("_count")
              for name in columns)
    return "、".join(dict.fromkeys(EVENT_NAMES.get(group, group) for group in groups))


def format_value(value):
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.4f}"
    return str(value)


def valid_id(text):
    return text.isascii() and text.isdecimal() and len(text) <= 19 and 0 < int(text) <= 2**63 - 1


def utc_rows(rows):
    return [{k: v.isoformat(sep=" ") if isinstance(v, dt.datetime) else v for k, v in row.items()}
            for row in rows]


def weekly_chart(weeks, alarms):
    fig = go.Figure()
    for state, color in (("complete", "#26746a"), ("partial", "#91bfb3")):
        rows = [w for w in weeks if w["observation_state"] == state]
        if rows:
            fig.add_bar(name=STATE_NAMES[state], x=[w["week_start_utc"] for w in rows],
                        y=[w["run_count"] for w in rows], marker_color=color,
                        hovertemplate="%{x|%Y-%m-%d} · %{y} 次<extra>%{fullData.name}</extra>")
    for state, symbol in (("unknown", "x"), ("before_first_observation", "line-ns")):
        dates = [w["week_start_utc"] for w in weeks if w["observation_state"] == state]
        if dates:
            fig.add_scatter(name=STATE_NAMES[state], mode="markers", x=dates, y=[0] * len(dates),
                            marker={"symbol": symbol, "color": "#68737a", "size": 8},
                            hovertemplate="%{x|%Y-%m-%d} · 无观测值<extra>%{fullData.name}</extra>")
    counts = {w["week_start_utc"]: w["run_count"] for w in weeks}
    for kind, color in (("burst", "#ce7429"), ("dormancy", "#9e4857"), ("recovery", "#365ea5")):
        dates = [r["alarm_week_utc"] for r in alarms if r["interval_type"] == kind]
        if dates:
            fig.add_scatter(name=ALARM_NAMES[kind], mode="markers", x=dates, y=[counts.get(day) for day in dates],
                            marker={"symbol": "diamond", "color": color, "size": 10},
                            hovertemplate="%{x|%Y-%m-%d} 当周<extra>%{fullData.name}报警</extra>")
    fig.update_layout(height=320, margin=dict(l=12, r=10, t=12, b=5), barmode="overlay",
                      legend=dict(orientation="h"), xaxis_title="UTC 周一", yaxis_title="运行次数")
    return fig


def show_workflow(explorer, repo, path):
    details = explorer.workflow(repo, path)
    profile, proto = details["profile"], details["prototype"]
    st.header("工作流画像")
    st.text(f"{repo}  /  {path}")
    a, b, c = st.columns(3)
    a.metric("运行次数", f"{profile['run_count']:,}")
    b.metric("活跃天数", profile["active_day_count"])
    c.metric("失败率", "—" if profile["failure_rate"] is None else f"{profile['failure_rate']:.1%}")
    st.caption("失败率 = 失败次数 ÷（成功次数 + 失败次数）")
    names = COURSE_PROTOTYPE_NAMES if explorer.sources.get("p06", {}).get("source_kind") == "course" else {}
    st.subheader(f"原型 {proto['id']} · {names.get(proto['name'], proto['name'])}")
    st.text(proto["rationale"])
    with st.expander("各组工作流数量与详细指标"):
        st.dataframe([{"原型": names.get(g["prototype_name_zh"], g["prototype_name_zh"]), "工作流数": g["count"]}
                      for g in sorted(explorer.prototypes.values(), key=lambda g: g["cluster_id"])],
                     hide_index=True, width="stretch")
        st.json(profile, expanded=False)
    st.subheader("每周运行次数与区间告警")
    st.plotly_chart(weekly_chart(details["weeks"], details["alarms"]), width="stretch")
    if details["alarms"]:
        st.dataframe([{"类型": ALARM_NAMES[a["interval_type"]], "开始周": a["start_week_utc"],
                       "结束周": a["end_week_utc"], "报警周": a["alarm_week_utc"],
                       "延迟（周）": a["detection_delay_weeks"], "边界": a["boundary"]}
                      for a in details["alarms"]], hide_index=True, width="stretch")
    else:
        freq = Counter(w["observation_state"] for w in details["weeks"])
        statuses = details["interval_statuses"]
        names = {"low_support": "历史记录不足", "below_threshold": "连续未运行的周数少于沉寂阈值", "spike": "运行次数仅在一周内突增"}
        explanation = "、".join(f"{names.get(code, code)} {count} 段" for code, count in statuses.items())
        st.info(f"这段时间没有区间告警。共观测到 {freq['complete']} 个完整周，另有 {freq['unknown']} 周缺少记录。"
                + (explanation + "。" if explanation else ""))
    return profile["run_count"]


def show_ranking(ranking, source):
    st.subheader("异常排名")
    if ranking["status"] == "outside_cohort":
        st.info("这次运行未进入两套模型的比较样本。")
        return
    if ranking["status"] == "excluded":
        st.info("这次运行通过了初选，没有参加模型排名。")
        st.text(f"排除原因：{ranking['exclusion']}")
        return
    split = ranking["split"]
    count = source["model_rows_by_split"][split]
    st.caption(f"{SPLIT_NAMES[split]}共 {count:,} 次运行。异常分数越高，排名越靠前。")
    a, b, c = st.columns(3)
    a.metric("只看运行记录", format_value(ranking["structured_rank"]))
    b.metric("加入日志后", format_value(ranking["joint_rank"]))
    change = ranking["rank_change"]
    movement = "—"
    if change is not None:
        movement = "持平" if change == 0 else f"{'升' if change > 0 else '降'} {abs(change)} 位"
    c.metric("排名变化", movement)
    if ranking["status"] == "structured_only":
        st.caption(f"只看运行记录得 {format_value(ranking['structured_score'])} 分。加入日志后的排名暂缺。")
    else:
        st.caption(f"只看运行记录得 {format_value(ranking['structured_score'])} 分，"
                   f"加入日志后得 {format_value(ranking['joint_score'])} 分。")


def show_evidence(explorer, detail):
    page = detail["log_evidence"]
    st.text(EVIDENCE_STATES[page["status"]])
    if page["parsed_attempts"] is not None:
        st.caption(f"共 {page['archive_count']} 份日志压缩包，程序从其中 {page['parsed_attempts']} 份"
                   f"读出 {page['eligible_lines']:,} 行有效文本。")
    if page["positive_signals"]:
        st.text("日志中记录的事件：" + event_names(page["positive_signals"]))
        if (detail["run"]["run_id"] == GATEWAY_RETRY_CASE
                and explorer.sources["p06"].get("source_kind") == "course"):
            st.caption(GATEWAY_RETRY_NOTE)
    if page.get("visibility_at_score") == "after_score":
        st.caption("这些日志记录出现在评分之后。")
    if not page["evidence_count"]:
        return
    run_id = detail["run"]["run_id"]
    selection = st.selectbox("选择第几次尝试", [None, *[a["attempt"] for a in detail["attempts"]]],
                             format_func=lambda a: "全部尝试" if a is None else f"第 {a} 次",
                             key=f"evidence-attempt:{run_id}")
    if selection is not None:
        page = explorer.evidence_page(detail, attempt=selection)
    count = page["matching_count"]
    if not count:
        st.info("这次尝试没有相应的日志摘录。")
        return
    if count > EVIDENCE_PAGE_SIZE:
        last = (count + EVIDENCE_PAGE_SIZE - 1) // EVIDENCE_PAGE_SIZE
        number = st.number_input("摘录页码", min_value=1, max_value=last, step=1,
                                 key=f"evidence-page:{run_id}:{selection}")
        if number > 1:
            page = explorer.evidence_page(detail, attempt=selection, offset=(number - 1) * EVIDENCE_PAGE_SIZE)
    st.caption(f"共 {count:,} 行。按文件名和行号可以在日志压缩包里找到原文。")
    st.dataframe([{"attempt": row["attempt"], "文件名": row["member"], "原始行号": row["line_no"],
                   "标签": "、".join(EVENT_NAMES.get(label, label) for label in row["labels"]), "日志摘录": row["redacted_excerpt"]}
                  for row in page["lines"]], hide_index=True, width="stretch")
    if any(row.get("excerpt_truncated") for row in page["lines"]):
        st.caption("较长摘录仅显示前 500 个字符。")


def show_run(explorer, detail):
    r = detail["run"]
    st.header(f"运行 {r['run_id']}")
    st.text(f"{r['event']}  ·  {r['status']}  ·  {r['conclusion'] or '结论缺失'}")
    a, b, c = st.columns(3)
    a.metric("运行分数", format_value(r["score"]))
    b.metric("耗时得分", format_value(r["elapsed_score"]))
    c.metric("平台尝试次数得分", format_value(r["retry_score"]))
    reason = r["reason"]
    st.text(f"{SCORE_REASONS.get(reason, '暂无评分说明')}。可供比较的历史运行次数为 {format_value(r['n_history'])}。")
    st.caption("耗时从创建算到最后更新，包含各次尝试之间的等待。总分取各项可用得分的最大值。")
    with st.expander("查看耗时、尝试次数和历史记录"):
        cols = ("created_at_utc", "score_at_utc", "history_start_utc", "history_end_utc", "n_elapsed",
                "median_seconds", "mad_seconds", "elapsed_seconds", "n_attempts", "tail_count", "run_attempts")
        st.dataframe(utc_rows([{k: r[k] for k in cols}]), hide_index=True, width="stretch")
    if "model_ranking" in detail:
        show_ranking(detail["model_ranking"], explorer.sources["p07"])
    st.subheader("每次尝试的日志")
    if detail["attempts"]:
        st.dataframe([{"attempt": a["attempt"], "仓库 TAR": a["tar_path"], "ZIP 成员": a["tar_member"],
                       "ZIP 字节数": a["archive_bytes"]} for a in detail["attempts"]],
                     hide_index=True, width="stretch")
        if "log_evidence" in detail:
            show_evidence(explorer, detail)
        else:
            st.info("已找到日志压缩包。加载解析结果后即可查看日志摘录。")
    else:
        st.info("这次运行没有可用的日志归档。")


def show_course_cases():
    result_file = Path(__file__).resolve().parents[2] / "reports/p08/p08_course_demo.json"
    report = read_json(result_file)
    cases = {case["run_id"]: case for case in report["cases"]}
    run_id = st.sidebar.selectbox("选择运行案例", list(cases))
    case = cases[run_id]
    st.caption(f"课程数据中的 {len(cases)} 个运行案例")
    st.header(f"运行 {run_id}")
    st.text(case["workflow_path"])
    name = case["prototype"]["name"]
    st.write(f"行为原型：{COURSE_PROTOTYPE_NAMES.get(name, name)}。{SCORE_REASONS[case['reason']]}。")
    st.caption(f"观测期内，这个工作流共有 {case['alarms']} 次区间告警。")
    if case["prototype"]["id"] == -1:
        st.caption("这个工作流只运行过一次。至少要有四个活跃周，才能判断沉寂。")
    timing = read_json(result_file.with_name("p08_t03_crosscheck.json"))
    if run_id == timing["run_id"]:
        run = timing["queries"]["Q1"]
        rank = timing["queries"]["Q2"]
        st.write(f"这次运行从创建到最后更新历时 {run['elapsed_seconds'] / 3600:.1f} 小时，"
                 f"期间平台尝试了 {run['run_attempts']} 次。同一工作流过去 {run['n_history']} 次运行的耗时中位数为"
                 f" {run['median_seconds'] / 60:.1f} 分钟。")
        st.caption(f"按耗时和平台尝试次数计算，这次运行的综合分为 {run['score']:.5f}，在 {rank['scored_runs']:,} 次两项都有得分的运行中"
                   f"排第 {rank['descending_rank']:,}。")
    show_ranking(case["model_ranking"], report)
    st.subheader("执行日志")
    evidence = case["log_evidence"]
    if not case["attempts"]:
        st.write("这次运行没有日志归档。")
        return
    if run_id == GATEWAY_RETRY_CASE and evidence["positive_signals"]:
        st.write(f"日志共 {evidence['eligible_lines']:,} 行有效文本。{GATEWAY_RETRY_NOTE}")
    elif evidence["positive_signals"]:
        st.write(f"读出了 {evidence['parsed_attempts']} 份日志，其中 {evidence['evidence_count']} 行"
                 f"记录了{event_names(evidence['positive_signals'])}。")
    else:
        st.write(f"读出了 {evidence['parsed_attempts']} 份日志，共 {evidence['eligible_lines']:,} 行有效文本。")
        st.caption(EVIDENCE_STATES[evidence["status"]])
    for line in evidence["lines"]:
        st.caption(f"尝试 {line['attempt']} · {line['member']} 第 {line['line_no']} 行")
        st.code(line["redacted_excerpt"], language=None)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, help="查询全部运行时指定 query.json")
    args = parser.parse_args()
    st.set_page_config(page_title="工作流行为查询 · 第 6 组", layout="wide")
    st.title("工作流行为查询")
    if args.config is None:
        show_course_cases()
        return
    config = args.config.resolve()
    try:
        signature = (str(config), config.read_bytes())
        if st.session_state.get("input_signature") != signature:
            with st.spinner("正在加载工作流和运行记录…"):
                explorer = Explorer(config)
            old = st.session_state.get("explorer")
            if old is not None:
                old.close()
            st.session_state.explorer = explorer
            st.session_state.input_signature = signature
        explorer = st.session_state.explorer
    except (OSError, ValueError, KeyError, duckdb.Error) as exc:
        st.error(f"无法打开数据：{exc}")
        return
    totals = explorer.sources["rows"]
    if any(explorer.sources.get(stage, {}).get("source_kind") == "fixture" for stage in ("p06", "p07")):
        st.warning("当前是模拟数据，页面中的日志和排名是演示样例。")
    st.caption(f"{MODE_NAMES[explorer.mode]} · {totals['profiles']:,} 个工作流 · {totals['runs']:,} 次运行 · "
               f"{explorer.sources['cluster_engine']} 聚类 · UTC")
    with st.sidebar:
        st.header("查询")
        linked_run = st.query_params.get("run", "")
        mode = st.radio("入口", ["按工作流", "按运行编号"], index=1 if linked_run else 0)
        if mode == "按运行编号":
            rid = st.text_input("运行编号", value=linked_run, placeholder="如 29189310525").strip()
        else:
            needle = st.text_input("工作流路径", placeholder=".github/workflows/").strip()
            repo_filter = st.text_input("仓库 ID（可选）").strip()
            if repo_filter and not valid_id(repo_filter):
                st.warning("请输入有效的十进制仓库 ID。")
                return
            candidates = explorer.find_workflows(needle, repo_id=int(repo_filter) if repo_filter else None)
            choice = st.selectbox("工作流（最多 50 项，优先精确路径）", candidates,
                                  format_func=lambda x: f"{x['repo_id']} · {x['workflow_path']}")
    if mode == "按运行编号":
        if not rid:
            st.info("输入运行编号可以查看工作流、评分和日志。")
            return
        if not valid_id(rid):
            st.warning("请输入有效的运行编号。")
            return
        detail = explorer.run(int(rid))
        if detail is None:
            st.info("数据中没有这个运行编号。")
            return
        show_workflow(explorer, detail["run"]["repo_id"], detail["run"]["workflow_path"])
        show_run(explorer, detail)
    elif choice:
        repo, path = choice["repo_id"], choice["workflow_path"]
        count = show_workflow(explorer, repo, path)
        st.subheader("运行记录")
        page = st.number_input("页码（每页 50 条）", min_value=1, max_value=(count+49)//50, step=1,
                               key=f"page:{repo}:{path}")
        runs = explorer.runs(repo, path, offset=(page-1)*50)
        st.dataframe(utc_rows(runs), hide_index=True, width="stretch")
        pick = st.selectbox("查看本页的运行", [r["run_id"] for r in runs], key=f"run:{repo}:{path}:{page}")
        if pick is not None:
            show_run(explorer, explorer.run(pick))
    else:
        st.info("没有匹配的工作流，请调整搜索条件。")


if __name__ == "__main__":
    main()
