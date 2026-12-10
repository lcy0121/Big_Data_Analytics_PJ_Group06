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
               "unknown": "覆盖未知", "before_first_observation": "首次观测前"}
MODE_NAMES = {"sample": "样本", "full": "全量"}
SCORE_REASONS = {
    "longer_elapsed": "耗时高于历史中位数", "shorter_elapsed": "耗时低于历史中位数",
    "unusual_retries": "重试分项最高", "elapsed_and_retries": "耗时与重试分项并列最高",
    "within_baseline": "可用分项均为零", "insufficient_history": "历史可比记录不足",
    "missing_metrics": "缺少耗时和尝试次数", "not_completed": "运行尚未完成", "skipped": "运行已跳过，仍计入工作流活动",
    "invalid_update_time": "更新时间无效", "missing_conclusion": "运行结论缺失",
}
EVIDENCE_STATES = {
    "missing_fingerprint": "已找到归档，当前批次缺少这次运行的日志解析记录。",
    "unparsed": "归档已收录，本批成功解析的 attempt 为 0。",
    "no_eligible_lines": "已有解析记录，可用于统计指纹的有效行数为 0。",
    "no_match": "全部归档均已解析，有效行中没有指纹命中。",
    "partial_no_match": "部分归档已解析，已统计的有效行中没有指纹命中。其余归档结果未知。",
    "hit_without_evidence": "run 级指纹有命中，本批未提供对应的证据行。",
    "evidence_available": "run 级指纹有命中，可查询本批收录的证据行。",
    "context_only": "本批提供了上下文行，run 级指纹均为零。",
    "evidence_without_fingerprint": "可以查看日志上下文，这次运行的指纹记录缺失。",
    "context_without_usable_fingerprint": "有可定位的上下文行，该 run 缺少可用的指纹统计。",
}
SPLIT_NAMES = {"train": "训练段", "validation": "验证段", "evaluation": "评估段"}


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
    st.caption("失败率分母为 success 与 failure 的运行数。")
    st.subheader(f"原型 {proto['id']} · {proto['name']}")
    st.text(proto["rationale"])
    with st.expander("原型分布与画像字段"):
        st.dataframe([{"原型": g["prototype_name_zh"], "工作流数": g["count"]}
                      for g in sorted(explorer.prototypes.values(), key=lambda g: g["cluster_id"])],
                     hide_index=True, width="stretch")
        st.json(profile, expanded=False)
    st.subheader("每周运行与生命周期报警")
    st.plotly_chart(weekly_chart(details["weeks"], details["alarms"]), width="stretch")
    if details["alarms"]:
        st.dataframe([{"类型": ALARM_NAMES[a["interval_type"]], "开始周": a["start_week_utc"],
                       "结束周": a["end_week_utc"], "报警周": a["alarm_week_utc"],
                       "延迟（周）": a["detection_delay_weeks"], "边界": a["boundary"]}
                      for a in details["alarms"]], hide_index=True, width="stretch")
    else:
        freq = Counter(w["observation_state"] for w in details["weeks"])
        statuses = details["interval_statuses"]
        names = {"low_support": "基线支持不足", "below_threshold": "沉寂时长未达阈值", "spike": "短时活动尖峰"}
        explanation = "、".join(f"{names.get(code, code)} {count} 段" for code, count in statuses.items())
        st.info(f"本批次没有达到检测阈值的区间。完整观测 {freq['complete']} 周，覆盖未知 {freq['unknown']} 周。"
                + (explanation + "。" if explanation else "检测器未记录候选区间。"))
    return profile["run_count"]


def show_ranking(ranking, source):
    st.subheader("异常分数与排名")
    if ranking["status"] == "outside_cohort":
        st.info("此 run 未进入该模型批次的候选清单。")
        return
    if ranking["status"] == "excluded":
        st.info("此 run 已登记为候选，但未参加该批次的模型评分。")
        st.text(f"排除原因：{ranking['exclusion']}")
        return
    split = ranking["split"]
    count = source["model_rows_by_split"][split]
    st.caption(f"{SPLIT_NAMES[split]} · 共 {count:,} 条参与排名的运行，名次 1 表示本段内模型评分最高。")
    a, b, c = st.columns(3)
    a.metric("结构化排名", format_value(ranking["structured_rank"]))
    b.metric("联合排名", format_value(ranking["joint_rank"]))
    change = ranking["rank_change"]
    movement = "—"
    if change is not None:
        movement = "持平" if change == 0 else f"{'升' if change > 0 else '降'} {abs(change)} 位"
    c.metric("排名变化", movement)
    if ranking["status"] == "structured_only":
        st.caption(f"结构化模型分数 {format_value(ranking['structured_score'])}。计算联合排名还需要同一批次的日志指纹。")
    else:
        st.caption(f"结构化模型分数 {format_value(ranking['structured_score'])}，"
                   f"联合模型分数 {format_value(ranking['joint_score'])}。")


def show_evidence(explorer, detail):
    page = detail["log_evidence"]
    st.text(EVIDENCE_STATES[page["status"]])
    if page["parsed_attempts"] is not None:
        st.caption(f"此 run 已解析 {page['parsed_attempts']} / {page['archive_count']} 个归档 attempt，"
                   f"有效行 {page['eligible_lines']:,}。")
    if page["positive_signals"]:
        st.text("run 命中的指纹：" + "、".join(page["positive_signals"]))
    if page.get("visibility_at_score") == "after_score":
        st.caption("这份指纹在评分后才可见，仅用于事后回看。")
    if not page["evidence_count"]:
        return
    run_id = detail["run"]["run_id"]
    selection = st.selectbox("证据 attempt", [None, *[a["attempt"] for a in detail["attempts"]]],
                             format_func=lambda a: "全部 attempt" if a is None else f"attempt {a}",
                             key=f"evidence-attempt:{run_id}")
    if selection is not None:
        page = explorer.evidence_page(detail, attempt=selection)
    count = page["matching_count"]
    if not count:
        st.info("当前 attempt 没有收录证据行。")
        return
    if count > EVIDENCE_PAGE_SIZE:
        last = (count + EVIDENCE_PAGE_SIZE - 1) // EVIDENCE_PAGE_SIZE
        number = st.number_input("证据页码", min_value=1, max_value=last, step=1,
                                 key=f"evidence-page:{run_id}:{selection}")
        if number > 1:
            page = explorer.evidence_page(detail, attempt=selection, offset=(number - 1) * EVIDENCE_PAGE_SIZE)
    st.caption(f"已收录 {count:,} 条证据行。成员文件与从 1 开始的行号定位到上表对应的 attempt ZIP。")
    st.dataframe([{"attempt": row["attempt"], "成员文件": row["member"], "原始行号": row["line_no"],
                   "标签": "、".join(row["labels"]), "脱敏摘录": row["redacted_excerpt"]}
                  for row in page["lines"]], hide_index=True, width="stretch")
    if any(row.get("excerpt_truncated") for row in page["lines"]):
        st.caption("较长摘录仅显示前 500 个字符。")


def show_run(explorer, detail):
    r = detail["run"]
    st.header(f"运行 {r['run_id']}")
    st.text(f"{r['event']}  ·  {r['status']}  ·  {r['conclusion'] or '结论缺失'}")
    a, b, c = st.columns(3)
    a.metric("运行分数", format_value(r["score"]))
    b.metric("耗时分项", format_value(r["elapsed_score"]))
    c.metric("重试分项", format_value(r["retry_score"]))
    reason = r["reason"]
    st.text(f"评分状态 {r['score_status']}  ·  {SCORE_REASONS.get(reason, '评分原因')}（{reason}）  ·  历史运行 {r['n_history']}")
    st.caption("耗时从创建算到最后更新，包含各次尝试之间的等待。运行分数取可用分项中的较高值。")
    with st.expander("评分时点、参照窗口与原始观测"):
        cols = ("created_at_utc", "score_at_utc", "history_start_utc", "history_end_utc", "n_elapsed",
                "median_seconds", "mad_seconds", "elapsed_seconds", "n_attempts", "tail_count", "run_attempts")
        st.dataframe(utc_rows([{k: r[k] for k in cols}]), hide_index=True, width="stretch")
    if "model_ranking" in detail:
        show_ranking(detail["model_ranking"], explorer.sources["p07"])
    st.subheader("归档 attempt 与证据")
    if detail["attempts"]:
        st.dataframe([{"attempt": a["attempt"], "仓库 TAR": a["tar_path"], "ZIP 成员": a["tar_member"],
                       "ZIP 字节数": a["archive_bytes"]} for a in detail["attempts"]],
                     hide_index=True, width="stretch")
        if "log_evidence" in detail:
            show_evidence(explorer, detail)
        else:
            st.info("已找到日志归档。接入这批日志的解析结果后，即可查看指纹和脱敏摘录。")
    else:
        st.info("这次运行没有可用的日志归档，可以查看基于运行指标的评分。")


def show_course_cases():
    result_file = Path(__file__).resolve().parents[2] / "reports/p08/p08_course_demo.json"
    report = read_json(result_file)
    cases = {case["run_id"]: case for case in report["cases"]}
    run_id = st.sidebar.selectbox("选择运行案例", list(cases))
    case = cases[run_id]
    st.caption(f"课程全量实验 · 随包展示 {len(cases)} 个已保存的案例")
    st.header(f"运行 {run_id}")
    st.text(case["workflow_path"])
    st.write(f"行为原型：{case['prototype']['name']}。{SCORE_REASONS[case['reason']]}。")
    st.caption(f"观测期内，这个工作流共有 {case['alarms']} 次区间告警。")
    timing = read_json(result_file.with_name("p08_t03_crosscheck.json"))
    if run_id == timing["run_id"]:
        run = timing["queries"]["Q1"]
        rank = timing["queries"]["Q2"]
        st.write(f"从创建到最后更新经过 {run['elapsed_seconds'] / 3600:.1f} 小时，"
                 f"期间平台尝试了 {run['run_attempts']} 次。过去 {run['n_history']} 次的中位历时为"
                 f" {run['median_seconds'] / 60:.1f} 分钟。")
        st.caption(f"按耗时与平台尝试次数计算，综合分为 {run['score']:.5f}，在 {rank['scored_runs']:,} 次完整可评分运行中"
                   f"排第 {rank['descending_rank']:,}。")
    show_ranking(case["model_ranking"], report["cluster_batches"]["p07"])
    st.subheader("日志证据")
    evidence = case["log_evidence"]
    if not case["attempts"]:
        st.write("这次运行没有日志归档。")
        return
    st.write(f"已解析 {evidence['parsed_attempts']} 次归档尝试，命中证据 {evidence['evidence_count']} 行。")
    if evidence["evidence_count"] == 0:
        st.caption(f"这批日志共有 {evidence['eligible_lines']:,} 行有效文本。")
    for line in evidence["lines"]:
        st.caption(f"尝试 {line['attempt']} · {line['member']} 第 {line['line_no']} 行")
        st.code(line["redacted_excerpt"], language=None)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, help="查询完整批次时指定 query.json")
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
        st.error(f"无法打开输入批次：{exc}")
        return
    totals = explorer.sources["rows"]
    if any(explorer.sources.get(stage, {}).get("source_kind") == "fixture" for stage in ("p06", "p07")):
        st.warning("当前是模拟数据，页面中的日志和排名是演示样例。")
    st.caption(f"{MODE_NAMES[explorer.mode]} · {totals['profiles']:,} 个工作流 · {totals['runs']:,} 次运行 · "
               f"{explorer.sources['cluster_engine']} 聚类 · UTC")
    with st.sidebar:
        st.header("查询")
        linked_run = st.query_params.get("run", "")
        mode = st.radio("入口", ["按工作流", "按 run ID"], index=1 if linked_run else 0)
        if mode == "按 run ID":
            rid = st.text_input("run ID", value=linked_run, placeholder="如 29189310525").strip()
        else:
            needle = st.text_input("工作流路径", placeholder=".github/workflows/").strip()
            repo_filter = st.text_input("仓库 ID（可选）").strip()
            if repo_filter and not valid_id(repo_filter):
                st.warning("请输入有效的十进制仓库 ID。")
                return
            candidates = explorer.find_workflows(needle, repo_id=int(repo_filter) if repo_filter else None)
            choice = st.selectbox("工作流（最多 50 项，优先精确路径）", candidates,
                                  format_func=lambda x: f"{x['repo_id']} · {x['workflow_path']}")
    if mode == "按 run ID":
        if not rid:
            st.info("输入 run ID 可查看其工作流、评分与归档。")
            return
        if not valid_id(rid):
            st.warning("请输入有效的十进制 run ID。")
            return
        detail = explorer.run(int(rid))
        if detail is None:
            st.info("本批次未收录此 run。")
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
        pick = st.selectbox("查看本页 run", [r["run_id"] for r in runs], key=f"run:{repo}:{path}:{page}")
        if pick is not None:
            show_run(explorer, explorer.run(pick))
    else:
        st.info("没有匹配的工作流，请调整搜索条件。")


if __name__ == "__main__":
    main()
